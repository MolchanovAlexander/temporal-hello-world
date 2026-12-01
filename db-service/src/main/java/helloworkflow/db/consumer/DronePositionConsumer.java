package helloworkflow.db.consumer;

import helloworkflow.db.dao.DronePositionDao;
import helloworkflow.db.websocket.DroneWebSocketHandler;
import helloworkflow.drone.proto.DronePosition;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class DronePositionConsumer {
  private final DronePositionDao dronePositionDao;
  private final DroneWebSocketHandler webSocketHandler;

  public DronePositionConsumer(
      DronePositionDao dronePositionDao, DroneWebSocketHandler webSocketHandler) {
    this.dronePositionDao = dronePositionDao;
    this.webSocketHandler = webSocketHandler;
  }

  @KafkaListener(topics = "${drone.kafka.topic}")
  public void consume(byte[] payload) throws com.google.protobuf.InvalidProtocolBufferException {
    DronePosition position = DronePosition.parseFrom(payload);
    long id = dronePositionDao.save(position);
    webSocketHandler.notifySaved(id);
  }
}
