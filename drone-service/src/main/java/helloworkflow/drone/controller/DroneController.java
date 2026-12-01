package helloworkflow.drone.controller;

import helloworkflow.drone.proto.DronePosition;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DroneController {
  private static final Logger logger = LoggerFactory.getLogger(DroneController.class);
  private static final long PUBLISH_TIMEOUT_SECONDS = 10;
  private static final int MAX_BATCH_SIZE = 1000;
  private static final List<String> TEST_DRONE_IDS = List.of("XPD001", "XPD002", "XPD003");

  private final KafkaTemplate<String, byte[]> kafkaTemplate;
  private final String topic;

  public DroneController(
    KafkaTemplate<String, byte[]> kafkaTemplate,
    @Value("${drone.kafka.topic}") String topic) {
    this.kafkaTemplate = kafkaTemplate;
    this.topic = topic;
  }

  @PostMapping(path = "/sendProtoBuf/", consumes = "application/x-protobuf")
  public ResponseEntity<String> sendProtoBuf(@RequestBody byte[] payload) {
    final DronePosition position;
    try {
      position = DronePosition.parseFrom(payload);
    } catch (com.google.protobuf.InvalidProtocolBufferException exception) {
        return ResponseEntity.badRequest().body("Invalid protobuf payload");
    }
    if (position.getDroneId().isBlank()) {
      return ResponseEntity.badRequest().body("Drone ID is required");
    }

    try {
      publish(position.getDroneId(), payload);
      return ResponseEntity.accepted()
          .contentType(MediaType.TEXT_PLAIN)
          .body("Drone position accepted");
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      logger.warn("Interrupted while publishing drone position to Kafka", exception);
      return ResponseEntity.internalServerError().body("Unable to publish drone position");
    } catch (ExecutionException | TimeoutException exception) {
      logger.warn("Failed to publish drone position to Kafka", exception);
      return ResponseEntity.internalServerError().body("Unable to publish drone position");
    }
  }

  @PostMapping(path = "/testBatch")
  public ResponseEntity<String> testBatch(@RequestParam("count") int count) {
    if (count < 1 || count > MAX_BATCH_SIZE) {
      return ResponseEntity.badRequest()
          .contentType(MediaType.TEXT_PLAIN)
          .body("Count must be between 1 and " + MAX_BATCH_SIZE);
    }

    ThreadLocalRandom random = ThreadLocalRandom.current();
    int published = 0;
    try {
      for (; published < count; published++) {
        DronePosition position =
            DronePosition.newBuilder()
                .setDroneId(TEST_DRONE_IDS.get(published % TEST_DRONE_IDS.size()))
                .setTimestamp(Instant.now().toEpochMilli())
                .setPos1(Double.toString(random.nextDouble(-90.0, 90.0)))
                .setPos2(Double.toString(random.nextDouble(-180.0, 180.0)))
                .build();
        publish(position.getDroneId(), position.toByteArray());
      }
      return ResponseEntity.accepted()
          .contentType(MediaType.TEXT_PLAIN)
          .body("Published " + published + " drone positions");
    } catch (InterruptedException exception) {
      Thread.currentThread().interrupt();
      logger.warn("Interrupted while publishing test batch to Kafka", exception);
      return ResponseEntity.internalServerError()
          .contentType(MediaType.TEXT_PLAIN)
          .body("Batch interrupted after publishing " + published + " of " + count + " positions");
    } catch (ExecutionException | TimeoutException exception) {
      logger.warn("Failed to publish test batch to Kafka after {} messages", published, exception);
      return ResponseEntity.internalServerError()
          .contentType(MediaType.TEXT_PLAIN)
          .body("Batch failed after publishing " + published + " of " + count + " positions");
    }
  }

  private void publish(String droneId, byte[] payload)
      throws InterruptedException, ExecutionException, TimeoutException {
    kafkaTemplate
        .send(topic, droneId, payload)
        .get(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS);
  }
}
