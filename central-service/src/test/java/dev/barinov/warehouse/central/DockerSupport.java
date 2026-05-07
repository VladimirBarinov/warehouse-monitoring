package dev.barinov.warehouse.central;

import org.testcontainers.DockerClientFactory;

public final class DockerSupport {

    private DockerSupport() {
    }

    public static boolean isAvailable() {
        try {
            return DockerClientFactory.instance().isDockerAvailable();
        } catch (Throwable t) {
            return false;
        }
    }
}
