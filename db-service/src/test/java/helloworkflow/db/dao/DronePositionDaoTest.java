package helloworkflow.db.dao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import helloworkflow.drone.proto.DronePosition;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;

class DronePositionDaoTest {
  @Test
  void savesPositionAndReturnsDatabaseId() {
    JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
    DronePositionDao dao = new DronePositionDao(jdbcTemplate);
    DronePosition position =
        DronePosition.newBuilder()
            .setTimestamp(1L)
            .setPos1("10")
            .setPos2("20")
            .setDroneId("XPD001")
            .build();
    when(jdbcTemplate.queryForObject(
            anyString(), eq(Long.class), eq("XPD001"), eq(1L), eq("10"), eq("20")))
        .thenReturn(42L);

    assertEquals(42L, dao.save(position));

    verify(jdbcTemplate)
        .queryForObject(
            contains("RETURNING id"),
            eq(Long.class),
            eq("XPD001"),
            eq(1L),
            eq("10"),
            eq("20"));
  }
}
