package helloworkflow.drone.controller;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import helloworkflow.drone.proto.DronePosition;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import org.mockito.ArgumentCaptor;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaTemplate;

class DroneControllerTest {
  @Test
  void testBatchPublishesRequestedNumberOfProtobufMessages() throws Exception {
    KafkaTemplate<String, byte[]> kafkaTemplate = mock(KafkaTemplate.class);
    when(kafkaTemplate.send(eq("drone-positions"), anyString(), any(byte[].class)))
        .thenReturn(CompletableFuture.completedFuture(null));
    DroneController controller = new DroneController(kafkaTemplate, "drone-positions");

    var response = controller.testBatch(6);

    assertEquals(HttpStatus.ACCEPTED, response.getStatusCode());
    assertEquals("Published 6 drone positions", response.getBody());

    ArgumentCaptor<String> droneIdCaptor = ArgumentCaptor.forClass(String.class);
    ArgumentCaptor<byte[]> payloadCaptor = ArgumentCaptor.forClass(byte[].class);
    verify(kafkaTemplate, times(6))
        .send(eq("drone-positions"), droneIdCaptor.capture(), payloadCaptor.capture());
    assertEquals(
        java.util.List.of("XPD001", "XPD002", "XPD003", "XPD001", "XPD002", "XPD003"),
        droneIdCaptor.getAllValues());

    var positions = new ArrayList<DronePosition>();
    for (byte[] payload : payloadCaptor.getAllValues()) {
      positions.add(DronePosition.parseFrom(payload));
    }
    assertEquals(
        droneIdCaptor.getAllValues(),
        positions.stream().map(DronePosition::getDroneId).toList());
  }

  @Test
  void testBatchRejectsInvalidCountWithoutPublishing() {
    KafkaTemplate<String, byte[]> kafkaTemplate = mock(KafkaTemplate.class);
    DroneController controller = new DroneController(kafkaTemplate, "drone-positions");

    var response = controller.testBatch(0);

    assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    verify(kafkaTemplate, never()).send(anyString(), anyString(), any(byte[].class));
  }

  @Test
  void sendProtoBufRejectsMissingDroneId() {
    KafkaTemplate<String, byte[]> kafkaTemplate = mock(KafkaTemplate.class);
    DroneController controller = new DroneController(kafkaTemplate, "drone-positions");
    byte[] payload =
        DronePosition.newBuilder()
            .setTimestamp(1L)
            .setPos1("10")
            .setPos2("20")
            .build()
            .toByteArray();

    var response = controller.sendProtoBuf(payload);

    assertEquals(HttpStatus.BAD_REQUEST, response.getStatusCode());
    assertEquals("Drone ID is required", response.getBody());
    verify(kafkaTemplate, never()).send(anyString(), anyString(), any(byte[].class));
  }

  @Test
  void sendProtoBufUsesDroneIdAsKafkaKey() {
    KafkaTemplate<String, byte[]> kafkaTemplate = mock(KafkaTemplate.class);
    when(kafkaTemplate.send(eq("drone-positions"), eq("XPD001"), any(byte[].class)))
        .thenReturn(CompletableFuture.completedFuture(null));
    DroneController controller = new DroneController(kafkaTemplate, "drone-positions");
    byte[] payload =
        DronePosition.newBuilder()
            .setDroneId("XPD001")
            .setTimestamp(1L)
            .setPos1("10")
            .setPos2("20")
            .build()
            .toByteArray();

    var response = controller.sendProtoBuf(payload);

    assertEquals(HttpStatus.ACCEPTED, response.getStatusCode());
    verify(kafkaTemplate).send("drone-positions", "XPD001", payload);
  }
}
