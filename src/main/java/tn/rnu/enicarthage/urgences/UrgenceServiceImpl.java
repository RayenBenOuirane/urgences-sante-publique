package tn.rnu.enicarthage.urgences;

import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class UrgenceServiceImpl extends UrgenceServiceGrpc.UrgenceServiceImplBase {
    private static final Logger logger = LoggerFactory.getLogger(UrgenceServiceImpl.class);

    // Stockage en mémoire des urgences
    private final Map<String, UrgenceData> urgences = new ConcurrentHashMap<>();
    private final Map<String, String> tokens = new ConcurrentHashMap<>();
    private final AtomicInteger urgenceCounter = new AtomicInteger(0);

    @Override
    public void signalerUrgence(UrgenceRequest request,
                                StreamObserver<UrgenceResponse> responseObserver) {

        logger.info("📞 Signalement d'urgence reçu - Type: {}, Gravité: {}",
                request.getType(), request.getGravite());

        try {
            // Validation des données
            if (request.getTelephone().isEmpty() || request.getLocalisation().isEmpty()) {
                responseObserver.onError(Status.INVALID_ARGUMENT
                        .withDescription("Données manquantes")
                        .asRuntimeException());
                return;
            }

            // Générer un ID unique
            String urgenceId = "URG-" + System.currentTimeMillis() + "-" +
                    urgenceCounter.incrementAndGet();

            // Créer l'urgence
            UrgenceData urgence = new UrgenceData(urgenceId, request);
            urgences.put(urgenceId, urgence);

            // Générer un token d'accès
            String token = generateToken(urgenceId);
            tokens.put(urgenceId, token);

            // Calculer le temps estimé
            int tempsEstime = calculateEstimatedTime(request.getGravite());

            // Construire la réponse
            UrgenceResponse response = UrgenceResponse.newBuilder()
                    .setUrgenceId(urgenceId)
                    .setMessage("Urgence prise en charge. Les secours sont en route.")
                    .setTempsEstimeMinutes(tempsEstime)
                    .setNumeroSuivi("SUIVI-" + urgenceId)
                    .setTokenAcces(token)
                    .build();

            responseObserver.onNext(response);
            responseObserver.onCompleted();

            logger.info("✅ Urgence {} créée - Temps estimé: {} min",
                    urgenceId, tempsEstime);

            // Simuler le début de l'intervention
            simulateIntervention(urgenceId);

        } catch (Exception e) {
            logger.error("❌ Erreur lors du signalement", e);
            responseObserver.onError(Status.INTERNAL
                    .withDescription("Erreur interne")
                    .asRuntimeException());
        }
    }

    @Override
    public void suivreUrgence(SuiviRequest request,
                              StreamObserver<SuiviResponse> responseObserver) {

        String urgenceId = request.getUrgenceId();
        String token = request.getToken();

        logger.info("🔍 Suivi demandé pour urgence: {}", urgenceId);

        // Vérifier le token
        if (!validateToken(urgenceId, token)) {
            responseObserver.onError(Status.UNAUTHENTICATED
                    .withDescription("Token invalide")
                    .asRuntimeException());
            return;
        }

        // Vérifier si l'urgence existe
        if (!urgences.containsKey(urgenceId)) {
            responseObserver.onError(Status.NOT_FOUND
                    .withDescription("Urgence non trouvée")
                    .asRuntimeException());
            return;
        }

        UrgenceData urgence = urgences.get(urgenceId);

        // Utiliser un Thread séparé pour le streaming
        new Thread(() -> {
            try {
                // Envoyer les mises à jour en streaming
                for (int i = 0; i < 5; i++) {
                    // Vérifier si le client est toujours connecté en capturant les exceptions
                    try {
                        SuiviResponse update = createUpdateResponse(urgence, i);
                        responseObserver.onNext(update);

                        // Attente entre les mises à jour
                        Thread.sleep(2000);

                        // Mettre à jour le statut
                        updateUrgenceStatus(urgence, i);
                    } catch (InterruptedException e) {
                        // Si le thread est interrompu
                        Thread.currentThread().interrupt();
                        logger.info("⏹️ Suivi interrompu pour urgence: {}", urgenceId);
                        break;
                    } catch (Exception e) {
                        // Si une exception se produit, le client s'est probablement déconnecté
                        logger.info("📡 Client déconnecté pendant le suivi de l'urgence: {}", urgenceId);
                        break;
                    }
                }

                // Toujours appeler onCompleted pour terminer proprement
                responseObserver.onCompleted();
                logger.info("📋 Suivi terminé pour urgence: {}", urgenceId);

            } catch (Exception e) {
                logger.error("Erreur lors du suivi", e);
                try {
                    responseObserver.onError(Status.INTERNAL
                            .withDescription("Erreur de suivi")
                            .asRuntimeException());
                } catch (Exception ex) {
                    // Ignorer si le client est déjà déconnecté
                }
            }
        }).start();
    }

    @Override
    public void getStatistiques(StatistiquesRequest request,
                                StreamObserver<StatistiquesResponse> responseObserver) {

        logger.info("📊 Statistiques demandées - Période: {}", request.getPeriode());

        try {
            StatistiquesResponse response = generateStatistics(request.getPeriode());
            responseObserver.onNext(response);
            responseObserver.onCompleted();

            logger.info("📊 Statistiques envoyées");

        } catch (Exception e) {
            logger.error("Erreur lors de la génération des statistiques", e);
            responseObserver.onError(Status.INTERNAL
                    .withDescription("Erreur statistiques")
                    .asRuntimeException());
        }
    }

    @Override
    public void healthCheck(HealthCheckRequest request,
                            StreamObserver<HealthCheckResponse> responseObserver) {

        logger.debug("🏥 Health check");

        HealthCheckResponse response = HealthCheckResponse.newBuilder()
                .setStatus("SERVING")
                .setMessage("Service Urgences opérationnel")
                .setTimestamp(LocalDateTime.now().toString())
                .build();

        responseObserver.onNext(response);
        responseObserver.onCompleted();
    }

    // Méthodes auxiliaires
    private String generateToken(String urgenceId) {
        return "TOKEN-" + urgenceId + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private boolean validateToken(String urgenceId, String token) {
        return tokens.getOrDefault(urgenceId, "").equals(token);
    }

    private int calculateEstimatedTime(Gravite gravite) {
        switch (gravite) {
            case CRITIQUE: return 5;
            case GRAVE: return 8;
            case MODEREE: return 12;
            case LEGERE: return 20;
            default: return 15;
        }
    }

    private SuiviResponse createUpdateResponse(UrgenceData urgence, int step) {
        String[] messages = {
                "Recherche des ressources disponibles...",
                "Équipe médicale assignée",
                "Véhicule en route vers le lieu",
                "Arrivée sur les lieux imminente",
                "Intervention en cours"
        };

        String[] positions = {
                "Centre de secours",
                "En route - 5km",
                "En route - 2km",
                "À proximité - 500m",
                "Sur les lieux"
        };

        return SuiviResponse.newBuilder()
                .setUrgenceId(urgence.getId())
                .setStatut(getStatusForStep(step))
                .setMessage(messages[step % messages.length])
                .setTimestamp(LocalDateTime.now().format(DateTimeFormatter.ISO_LOCAL_TIME))
                .setPosition(positions[step % positions.length])
                .setDistanceMetres(calculateDistance(step))
                .setTempsEstimeMinutes(calculateRemainingTime(step))
                .build();
    }

    private void updateUrgenceStatus(UrgenceData urgence, int step) {
        if (step == 2) {
            urgence.setStatut(Statut.INTERVENTION_EN_ROUTE);
        } else if (step == 4) {
            urgence.setStatut(Statut.SUR_LIEU);
        }
    }

    private Statut getStatusForStep(int step) {
        switch (step) {
            case 0: return Statut.SIGNALEE;
            case 1: return Statut.EN_COURS;
            case 2: return Statut.INTERVENTION_EN_ROUTE;
            case 3: return Statut.INTERVENTION_EN_ROUTE;
            case 4: return Statut.SUR_LIEU;
            default: return Statut.EN_COURS;
        }
    }

    private int calculateDistance(int step) {
        return 5000 - (step * 1000);
    }

    private int calculateRemainingTime(int step) {
        return 10 - (step * 2);
    }

    private void simulateIntervention(String urgenceId) {
        new Thread(() -> {
            try {
                Thread.sleep(30000); // 30 secondes
                UrgenceData urgence = urgences.get(urgenceId);
                if (urgence != null) {
                    urgence.setStatut(Statut.TERMINEE);
                    logger.info("🚑 Intervention terminée pour urgence: {}", urgenceId);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.warn("Simulation d'intervention interrompue pour urgence: {}", urgenceId);
            }
        }).start();
    }

    private StatistiquesResponse generateStatistics(String periode) {
        Map<String, Integer> parType = new HashMap<>();
        parType.put("ACCIDENT", 25);
        parType.put("INCENDIE", 15);
        parType.put("AMBULANCE", 40);
        parType.put("ARRET_CARDIAQUE", 5);
        parType.put("MALAISE", 15);

        Map<String, Integer> parGravite = new HashMap<>();
        parGravite.put("LEGERE", 30);
        parGravite.put("MODEREE", 40);
        parGravite.put("GRAVE", 20);
        parGravite.put("CRITIQUE", 10);

        return StatistiquesResponse.newBuilder()
                .setTotalUrgences(100)
                .setUrgencesTraitees(95)
                .setTempsMoyenMinutes(12)
                .putAllParType(parType)
                .putAllParGravite(parGravite)
                .build();
    }

    // Classe interne pour stocker les données d'urgence
    private static class UrgenceData {
        private final String id;
        private final UrgenceRequest request;
        private Statut statut;
        private final LocalDateTime creationTime;

        public UrgenceData(String id, UrgenceRequest request) {
            this.id = id;
            this.request = request;
            this.statut = Statut.SIGNALEE;
            this.creationTime = LocalDateTime.now();
        }

        public String getId() { return id; }
        public UrgenceRequest getRequest() { return request; }
        public Statut getStatut() { return statut; }
        public void setStatut(Statut statut) { this.statut = statut; }
        public LocalDateTime getCreationTime() { return creationTime; }
    }
}