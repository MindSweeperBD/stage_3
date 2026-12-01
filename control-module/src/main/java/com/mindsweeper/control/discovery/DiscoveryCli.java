package com.mindsweeper.control.discovery;

import com.mindsweeper.control.config.ControlConfig;

public final class DiscoveryCli {

    public static void main(String[] args)
            throws Exception {

        var config =
                ControlConfig.fromEnvironment();

        var discovery =
                new ServiceDiscovery(
                        new ConsulHttp(config)
                );

        if (args.length == 2
                && args[0].equals("list")) {

            discovery.ready(args[1])
                    .forEach(System.out::println);

        } else if (args.length == 5
                && args[0].equals("register")) {

            discovery.register(
                    args[1],
                    args[2],
                    args[3],
                    Integer.parseInt(args[4])
            );

        } else if (args.length == 2
                && args[0].equals("deregister")) {

            discovery.deregister(args[1]);

        } else {

            throw new IllegalArgumentException(
                    "list SERVICE | "
                    + "register SERVICE ID ADDRESS PORT | "
                    + "deregister ID"
            );
        }
    }
}
