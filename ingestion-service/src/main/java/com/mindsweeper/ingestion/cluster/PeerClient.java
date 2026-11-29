package com.mindsweeper.ingestion.cluster;

import com.mindsweeper.ingestion.storage.BookBundle;

import java.util.List;
import java.util.Optional;

public interface PeerClient {

    Optional<BookBundle> fetchFromPeer(int bookId);

    int replicateToPeers(BookBundle bundle);

    List<String> peerUrls();
}
