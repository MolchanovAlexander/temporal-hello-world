package helloworkflow.db.dao;

import helloworkflow.drone.proto.DronePosition;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

@Repository
public class DronePositionDao {
  private static final String INSERT_SQL =
      """
      INSERT INTO drone_position (drone_id, timestamp, pos1, pos2)
      VALUES (?, ?, ?, ?)
      RETURNING id
      """;

  private final JdbcTemplate jdbcTemplate;

  public DronePositionDao(JdbcTemplate jdbcTemplate) {
    this.jdbcTemplate = jdbcTemplate;
  }

  public long save(DronePosition position) {
    return jdbcTemplate.queryForObject(
        INSERT_SQL,
        Long.class,
        position.getDroneId(),
        position.getTimestamp(),
        position.getPos1(),
        position.getPos2());
  }
}
