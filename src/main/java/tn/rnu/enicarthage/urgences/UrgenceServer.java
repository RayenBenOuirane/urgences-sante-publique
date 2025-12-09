package tn.rnu.enicarthage.urgences;


import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.concurrent.TimeUnit;

public class UrgenceServer {
    private static final Logger logger = LoggerFactory.getLogger(UrgenceServer.class);
    private Server server;

    public void start(int port) throws IOException {
        server = ServerBuilder.forPort(port)
                .addService(new UrgenceServiceImpl())
                .build()
                .start();

        logger.info("🚑 Serveur Urgences démarré sur le port {}", port);
        logger.info("✅ Service prêt à recevoir des appels d'urgence");

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            logger.info("🛑 Arrêt du serveur...");
            try {
                UrgenceServer.this.stop();
            } catch (InterruptedException e) {
                logger.error("Erreur lors de l'arrêt", e);
            }
            logger.info("👋 Serveur arrêté");
        }));
    }

    private void stop() throws InterruptedException {
        if (server != null) {
            server.shutdown().awaitTermination(30, TimeUnit.SECONDS);
        }
    }

    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    public static void main(String[] args) throws IOException, InterruptedException {
        int port = 9090;

        if (args.length > 0) {
            port = Integer.parseInt(args[0]);
        }

        UrgenceServer server = new UrgenceServer();
        server.start(port);
        server.blockUntilShutdown();
    }
}