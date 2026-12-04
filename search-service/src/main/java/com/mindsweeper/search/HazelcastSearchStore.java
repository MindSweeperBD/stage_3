package com.mindsweeper.search;

import com.google.gson.Gson;
import com.hazelcast.config.Config;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.PartitionGroupConfig.MemberGroupType;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.Partition;
import com.hazelcast.cluster.Member;
import com.hazelcast.map.MapPartitionLostEvent;
import com.hazelcast.map.listener.MapPartitionLostListener;

import java.io.IOException;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class HazelcastSearchStore implements SearchDataStore {
    private static final Gson JSON = new Gson();

    private static final String POSTINGS_MAP = "search-postings-v1";
    private static final String BOOKS_MAP = "search-books-v1";
    private static final String CONTROL_MAP = "search-control-v1";
    private static final String LOCK_KEY = "__publish_lock__";
    private static final String CURRENT_VERSION = "current-version";
    private static final String PREVIOUS_VERSION = "previous-version";

    private final DatamartStore localSource;
    private final HazelcastInstance hazelcast;
    private final IMap<String, List<Integer>> postings;
    private final IMap<String, DatamartStore.BookRecord> books;
    private final IMap<String, String> control;
    private final int minimumMembers;
    private final int backupCount;
    private final int postingChunkSize;
    private final boolean publisherEnabled;
    private final ThreadLocal<String> requestVersion = new ThreadLocal<>();
    private final AtomicInteger lostPartitionEvents = new AtomicInteger();
    private final AtomicBoolean minimumMembersObserved = new AtomicBoolean(false);

    public HazelcastSearchStore(DatamartStore localSource) throws IOException, SQLException {
        this.localSource = localSource;
        this.minimumMembers = Integer.parseInt(System.getenv().getOrDefault("HAZELCAST_MIN_MEMBERS", "1"));
        this.backupCount = Integer.parseInt(System.getenv().getOrDefault("HAZELCAST_BACKUP_COUNT", "1"));
        this.postingChunkSize = Integer.parseInt(System.getenv().getOrDefault("HAZELCAST_POSTINGS_CHUNK_SIZE", "2048"));
        if (postingChunkSize < 1) {
            throw new IllegalArgumentException("HAZELCAST_POSTINGS_CHUNK_SIZE must be positive");
        }
        this.publisherEnabled = Boolean.parseBoolean(System.getenv().getOrDefault("HAZELCAST_PUBLISHER", "false"));
        this.hazelcast = Hazelcast.newHazelcastInstance(createConfig());
        this.postings = hazelcast.getMap(POSTINGS_MAP);
        this.books = hazelcast.getMap(BOOKS_MAP);
        this.control = hazelcast.getMap(CONTROL_MAP);
        MapPartitionLostListener lostListener = new MapPartitionLostListener() {
            @Override
            public void partitionLost(MapPartitionLostEvent event) {
                lostPartitionEvents.incrementAndGet();
                System.err.printf("[HazelcastPartitionLost] map=%s partition=%d member=%s%n",
                        event.getSource(), event.getPartitionId(), event.getMember());
            }
        };
        this.postings.addPartitionLostListener(lostListener);
        this.books.addPartitionLostListener(lostListener);
        this.control.addPartitionLostListener(lostListener);
        refreshIfChanged();
    }

    private Config createConfig() {
        String clusterName = System.getenv().getOrDefault("HAZELCAST_CLUSTER_NAME", "mindsweeper-search-b");
        int port = Integer.parseInt(System.getenv().getOrDefault("HAZELCAST_PORT", "5701"));
        String bindAddress = System.getenv().getOrDefault("HAZELCAST_BIND_ADDRESS", "").trim();
        String members = System.getenv().getOrDefault("HAZELCAST_MEMBERS", "127.0.0.1:5701");

        Config config = new Config();
        config.setClusterName(clusterName);
        config.setProperty("hazelcast.logging.type", "slf4j");

        MapConfig postingsConfig = new MapConfig(POSTINGS_MAP);
        postingsConfig.setBackupCount(backupCount);
        MapConfig booksConfig = new MapConfig(BOOKS_MAP);
        booksConfig.setBackupCount(backupCount);
        MapConfig controlConfig = new MapConfig(CONTROL_MAP);
        controlConfig.setBackupCount(backupCount);
        config.addMapConfig(postingsConfig);
        config.addMapConfig(booksConfig);
        config.addMapConfig(controlConfig);

        config.getPartitionGroupConfig().setEnabled(true);
        config.getPartitionGroupConfig().setGroupType(MemberGroupType.HOST_AWARE);

        config.getNetworkConfig().setPort(port);
        config.getNetworkConfig().setPortAutoIncrement(true);
        if (!bindAddress.isBlank()) {
            config.getNetworkConfig().getInterfaces().setEnabled(true).addInterface(bindAddress);
        }

        config.getNetworkConfig().getJoin().getMulticastConfig().setEnabled(false);
        config.getNetworkConfig().getJoin().getTcpIpConfig().setEnabled(true);
        for (String member : members.split(",")) {
            String address = member.trim();
            if (!address.isEmpty()) {
                config.getNetworkConfig().getJoin().getTcpIpConfig().addMember(address);
            }
        }
        return config;
    }

    @Override
    public boolean refreshIfChanged() throws IOException, SQLException {
        if (!publisherEnabled || !localSource.sourceFilesAvailable()) {
            return false;
        }

        String newVersion = localSource.version();
        boolean repairAfterPartitionLoss = lostPartitionEvents.get() > 0;
        if (newVersion.equals(control.get(CURRENT_VERSION)) && !repairAfterPartitionLoss) {
            return false;
        }

        control.lock(LOCK_KEY);
        try {
            newVersion = localSource.version();
            String currentVersion = control.get(CURRENT_VERSION);
            repairAfterPartitionLoss = lostPartitionEvents.get() > 0;
            if (newVersion.equals(currentVersion) && !repairAfterPartitionLoss) {
                return false;
            }

            Map<String, List<Integer>> sourcePostings = localSource.getAllPostings();
            Map<Integer, DatamartStore.BookRecord> sourceBooks = localSource.getAllBooks();
            DatamartStore.FilterOptions filters = localSource.getAvailableFilters();
            if (!newVersion.equals(localSource.version())) {
                throw new IOException("Datamart changed while a distributed index snapshot was being prepared; retrying on next refresh");
            }

            Map<String, List<Integer>> postingsBatch = new HashMap<>();
            Map<String, String> chunkMetadata = new HashMap<>();
            for (Map.Entry<String, List<Integer>> entry : sourcePostings.entrySet()) {
                List<Integer> ids = entry.getValue() == null ? List.of() : entry.getValue();
                int chunks = (ids.size() + postingChunkSize - 1) / postingChunkSize;
                chunkMetadata.put(chunkCountKey(newVersion, entry.getKey()), Integer.toString(chunks));
                for (int chunk = 0; chunk < chunks; chunk++) {
                    int start = chunk * postingChunkSize;
                    int end = Math.min(start + postingChunkSize, ids.size());
                    postingsBatch.put(postingKey(newVersion, entry.getKey(), chunk),
                            List.copyOf(ids.subList(start, end)));
                    if (postingsBatch.size() >= 500) {
                        postings.putAll(postingsBatch);
                        postingsBatch.clear();
                    }
                }
            }
            if (!postingsBatch.isEmpty()) {
                postings.putAll(postingsBatch);
            }
            if (!chunkMetadata.isEmpty()) {
                control.putAll(chunkMetadata);
            }

            Map<String, DatamartStore.BookRecord> booksBatch = new HashMap<>();
            for (Map.Entry<Integer, DatamartStore.BookRecord> entry : sourceBooks.entrySet()) {
                booksBatch.put(bookKey(newVersion, entry.getKey()), entry.getValue());
                if (booksBatch.size() >= 500) {
                    books.putAll(booksBatch);
                    booksBatch.clear();
                }
            }
            if (!booksBatch.isEmpty()) {
                books.putAll(booksBatch);
            }

            control.put("filters:" + newVersion, JSON.toJson(filters));
            control.put("books-count:" + newVersion, Integer.toString(sourceBooks.size()));
            control.put("terms-count:" + newVersion, Integer.toString(sourcePostings.size()));
            String probeTerm = sourcePostings.entrySet().stream()
                    .filter(entry -> entry.getValue() != null && !entry.getValue().isEmpty())
                    .map(Map.Entry::getKey)
                    .findFirst()
                    .orElse("");
            String probeBookId = sourceBooks.keySet().stream()
                    .findFirst()
                    .map(String::valueOf)
                    .orElse("");
            control.put("probe-term:" + newVersion, probeTerm);
            control.put("probe-book-id:" + newVersion, probeBookId);
            control.put("published-at:" + newVersion, Long.toString(System.currentTimeMillis()));

            String retiredVersion = control.get(PREVIOUS_VERSION);
            control.put(PREVIOUS_VERSION, currentVersion == null ? "" : currentVersion);
            control.put(CURRENT_VERSION, newVersion);

            if (retiredVersion != null && !retiredVersion.isBlank()
                    && !retiredVersion.equals(currentVersion)
                    && !retiredVersion.equals(newVersion)) {
                removeGeneration(retiredVersion);
            }
            int liveMembers = hazelcast.getCluster().getMembers().size();
            if (liveMembers >= minimumMembers && hazelcast.getPartitionService().isClusterSafe()) {
                minimumMembersObserved.set(true);
                lostPartitionEvents.set(0);
            }

            System.out.printf(
                    "[HazelcastIndex] published version=%s books=%d terms=%d members=%d%n",
                    newVersion, sourceBooks.size(), sourcePostings.size(), hazelcast.getCluster().getMembers().size()
            );
            return true;
        } finally {
            control.unlock(LOCK_KEY);
        }
    }

    private void removeGeneration(String version) {
        String prefix = version + "::";
        for (String key : postings.keySet()) {
            if (key.startsWith(prefix)) {
                postings.remove(key);
            }
        }
        for (String key : books.keySet()) {
            if (key.startsWith(prefix)) {
                books.remove(key);
            }
        }
        control.remove("filters:" + version);
        control.remove("books-count:" + version);
        control.remove("terms-count:" + version);
        control.remove("probe-term:" + version);
        control.remove("probe-book-id:" + version);
        control.remove("published-at:" + version);
        String chunkPrefix = "posting-chunks:" + version + ":";
        for (String key : control.keySet()) {
            if (key.startsWith(chunkPrefix)) {
                control.remove(key);
            }
        }
    }

    @Override
    public void beginRead() {
        requestVersion.set(control.get(CURRENT_VERSION));
    }

    @Override
    public void endRead() {
        requestVersion.remove();
    }

    private String readVersion() {
        String snapshot = requestVersion.get();
        return snapshot == null ? control.get(CURRENT_VERSION) : snapshot;
    }

    @Override
    public Set<Integer> getPostings(String term) {
        String currentVersion = readVersion();
        if (currentVersion == null || term == null) {
            return Set.of();
        }
        String normalizedTerm = term.toLowerCase(Locale.ROOT);
        int chunkCount = parseCount(control.get(chunkCountKey(currentVersion, normalizedTerm)));
        if (chunkCount <= 0) {
            return Set.of();
        }

        Set<String> keys = new LinkedHashSet<>();
        for (int chunk = 0; chunk < chunkCount; chunk++) {
            keys.add(postingKey(currentVersion, normalizedTerm, chunk));
        }
        Map<String, List<Integer>> chunks = postings.getAll(keys);
        Set<Integer> ids = new LinkedHashSet<>();
        for (List<Integer> chunk : chunks.values()) {
            if (chunk != null) {
                ids.addAll(chunk);
            }
        }
        return Set.copyOf(ids);
    }

    @Override
    public Map<Integer, DatamartStore.BookRecord> getBooksByIds(Collection<Integer> bookIds) {
        if (bookIds == null || bookIds.isEmpty()) {
            return Map.of();
        }
        String currentVersion = readVersion();
        if (currentVersion == null) {
            return Map.of();
        }

        List<String> keys = new ArrayList<>(bookIds.size());
        Map<String, Integer> idsByKey = new HashMap<>();
        for (Integer id : bookIds) {
            String key = bookKey(currentVersion, id);
            keys.add(key);
            idsByKey.put(key, id);
        }

        Map<String, DatamartStore.BookRecord> distributed = books.getAll(Set.copyOf(keys));
        Map<Integer, DatamartStore.BookRecord> result = new HashMap<>();
        for (Map.Entry<String, DatamartStore.BookRecord> entry : distributed.entrySet()) {
            Integer id = idsByKey.get(entry.getKey());
            if (id != null && entry.getValue() != null) {
                result.put(id, entry.getValue());
            }
        }
        return result;
    }

    @Override
    public DatamartStore.FilterOptions getAvailableFilters() {
        String currentVersion = readVersion();
        if (currentVersion == null) {
            return new DatamartStore.FilterOptions(List.of(), List.of(), List.of());
        }
        String json = control.get("filters:" + currentVersion);
        if (json == null) {
            return new DatamartStore.FilterOptions(List.of(), List.of(), List.of());
        }
        return JSON.fromJson(json, DatamartStore.FilterOptions.class);
    }

    @Override
    public DatamartStore.StoreStats stats() {
        String currentVersion = control.get(CURRENT_VERSION);
        if (currentVersion == null) {
            return new DatamartStore.StoreStats(0, 0, false, false);
        }
        int bookCount = parseCount(control.get("books-count:" + currentVersion));
        int termCount = parseCount(control.get("terms-count:" + currentVersion));
        return new DatamartStore.StoreStats(bookCount, termCount, true, true);
    }

    @Override
    public boolean isReady() {
        String currentVersion = control.get(CURRENT_VERSION);
        int members = hazelcast.getCluster().getMembers().size();
        DatamartStore.StoreStats current = stats();
        if (members >= minimumMembers) {
            minimumMembersObserved.set(true);
            if (!hazelcast.getPartitionService().isClusterSafe()) {
                return false;
            }
        } else if (!minimumMembersObserved.get()) {
            return false;
        }

        if (currentVersion == null || currentVersion.isBlank()
                || current.indexed_books() <= 0 || current.indexed_terms() <= 0
                || lostPartitionEvents.get() > 0) {
            return false;
        }

        String probeTerm = control.get("probe-term:" + currentVersion);
        String probeBookId = control.get("probe-book-id:" + currentVersion);
        String filtersJson = control.get("filters:" + currentVersion);
        if (probeTerm == null || probeTerm.isBlank() || probeBookId == null || probeBookId.isBlank()
                || filtersJson == null || filtersJson.isBlank()) {
            return false;
        }

        try {
            int bookId = Integer.parseInt(probeBookId);
            int chunkCount = parseCount(control.get(chunkCountKey(currentVersion, probeTerm)));
            List<Integer> samplePostings = chunkCount > 0
                    ? postings.get(postingKey(currentVersion, probeTerm, 0)) : null;
            DatamartStore.BookRecord sampleBook = books.get(bookKey(currentVersion, bookId));
            return samplePostings != null && !samplePostings.isEmpty() && sampleBook != null;
        } catch (RuntimeException e) {
            return false;
        }
    }

    @Override
    public String version() {
        return control.get(CURRENT_VERSION) == null ? "unpublished" : control.get(CURRENT_VERSION);
    }

    @Override
    public Map<String, Object> diagnostics() {
        DatamartStore.StoreStats current = stats();
        List<String> memberAddresses = new ArrayList<>();
        for (Member member : hazelcast.getCluster().getMembers()) {
            memberAddresses.add(member.getAddress().toString());
        }

        Map<String, Integer> partitionsByOwner = new TreeMap<>();
        List<Map<String, Object>> partitionLayout = new ArrayList<>();
        for (Partition partition : hazelcast.getPartitionService().getPartitions()) {
            String owner = partition.getOwner() == null
                    ? null : partition.getOwner().getAddress().toString();
            if (owner != null) {
                partitionsByOwner.merge(owner, 1, Integer::sum);
            }
            Map<String, Object> partitionInfo = new LinkedHashMap<>();
            partitionInfo.put("partition_id", partition.getPartitionId());
            partitionInfo.put("primary_owner", owner);
            partitionLayout.add(partitionInfo);
        }

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("architecture", "hazelcast");
        result.put("cluster_name", hazelcast.getConfig().getClusterName());
        result.put("local_member", hazelcast.getCluster().getLocalMember().getAddress().toString());
        result.put("members", memberAddresses);
        result.put("member_count", memberAddresses.size());
        result.put("minimum_members", minimumMembers);
        result.put("minimum_members_observed", minimumMembersObserved.get());
        result.put("cluster_safe", hazelcast.getPartitionService().isClusterSafe());
        result.put("publisher_enabled", publisherEnabled);
        result.put("partition_count", hazelcast.getPartitionService().getPartitions().size());
        result.put("primary_partitions_by_owner", partitionsByOwner);
        result.put("partition_layout", partitionLayout);
        result.put("partition_lost_events", lostPartitionEvents.get());
        result.put("backup_count", backupCount);
        result.put("postings_chunk_size", postingChunkSize);
        result.put("postings_local_owned_entries", postings.getLocalMapStats().getOwnedEntryCount());
        result.put("postings_local_backup_entries", postings.getLocalMapStats().getBackupEntryCount());
        result.put("books_local_owned_entries", books.getLocalMapStats().getOwnedEntryCount());
        result.put("books_local_backup_entries", books.getLocalMapStats().getBackupEntryCount());
        result.put("control_local_owned_entries", control.getLocalMapStats().getOwnedEntryCount());
        result.put("control_local_backup_entries", control.getLocalMapStats().getBackupEntryCount());
        result.put("indexed_books", current.indexed_books());
        result.put("indexed_terms", current.indexed_terms());
        result.put("index_version", version());
        result.put("postings_map", POSTINGS_MAP);
        result.put("books_map", BOOKS_MAP);
        return result;
    }

    @Override
    public void close() {
        if (hazelcast.getLifecycleService().isRunning()) {
            hazelcast.shutdown();
        }
    }

    private static String postingKey(String version, String term, int chunk) {
        return version + "::" + term + "::" + chunk;
    }

    private static String chunkCountKey(String version, String term) {
        return "posting-chunks:" + version + ":" + term;
    }

    private static String bookKey(String version, int bookId) {
        return version + "::" + bookId;
    }

    private static int parseCount(String value) {
        if (value == null) {
            return 0;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException ignored) {
            return 0;
        }
    }
}
