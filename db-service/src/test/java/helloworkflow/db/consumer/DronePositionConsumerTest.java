package helloworkflow.db.consumer;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import helloworkflow.db.dao.DronePositionDao;
import helloworkflow.db.websocket.DroneWebSocketHandler;
import helloworkflow.drone.proto.DronePosition;
import org.junit.jupiter.api.Test;

class DronePositionConsumerTest {
  @Test
  void notifiesWithIdReturnedByDatabase() throws Exception {
    DronePositionDao dronePositionDao = mock(DronePositionDao.class);
    DroneWebSocketHandler webSocketHandler = mock(DroneWebSocketHandler.class);
    DronePositionConsumer consumer = new DronePositionConsumer(dronePositionDao, webSocketHandler);
    long timestamp = 1L;
    byte[] payload =
        DronePosition.newBuilder()
            .setTimestamp(timestamp)
            .setPos1("10")
            .setPos2("20")
            .setDroneId("XPD001")
            .build()
            .toByteArray();

    DronePosition position = DronePosition.parseFrom(payload);
    when(dronePositionDao.save(position)).thenReturn(42L);

    consumer.consume(payload);

    verify(dronePositionDao).save(position);
    verify(webSocketHandler).notifySaved(42L);
  }
}
