package com.valxel.worker.search;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.valxel.worker.events.Event;
import com.valxel.worker.events.InvalidEventException;
import com.valxel.worker.events.Position;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.ObjectMapper;

/** The index and its query function against real Postgres (Testcontainers; needs Docker). */
@SpringBootTest
@Testcontainers
class SearchIntegrationTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:16-alpine");

    @Container
    @ServiceConnection
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

    @Autowired JdbcClient jdbc;
    @Autowired ObjectMapper mapper;
    @Autowired DocumentUpsertedHandler upserts;
    @Autowired DocumentDeletedHandler deletes;

    private long offset;

    @BeforeEach
    void clean() {
        jdbc.sql("truncate search_documents, search_deleted, applied_events").update();
    }

    private Event event(String type, String data) {
        return Event.parse("""
                {"specversion":"1.0","id":"e-%d","source":"shop/catalog-api","type":"%s","data":%s}"""
                .formatted(++offset, type, data), mapper);
    }

    private void upsert(String id, String tenant, String title, String body, String readers, long at) {
        upserts.apply(event(DocumentUpsertedHandler.TYPE, """
                {"id":"%s","kind":"product","tenant":"%s","title":"%s","body":"%s","readers":%s,"url":"/p/%s"}"""
                .formatted(id, tenant, title, body, readers, id)), new Position("t", 0, at));
    }

    private void delete(String id, long at) {
        deletes.apply(event(DocumentDeletedHandler.TYPE, "{\"id\":\"%s\"}".formatted(id)), new Position("t", 0, at));
    }

    private List<String> search(String q, String tenant, String... principals) {
        return jdbc.sql("select id from search_documents_for(:q, :tenant, :principals)")
                .param("q", q).param("tenant", tenant).param("principals", principals)
                .query(String.class).list();
    }

    @Test
    void findsByStemmedWordsTitleFirst() {
        upsert("d-1", "t1", "Garden hose", "Watering made easy", "[\"public\"]", 1);
        upsert("d-2", "t1", "Watering can", "For a small garden", "[\"public\"]", 2);
        assertThat(search("gardens", "t1", "public")).containsExactly("d-1", "d-2");
        assertThat(search("garden -hose", "t1", "public")).containsExactly("d-2");
        assertThat(jdbc.sql("select snippet from search_documents_for('watering', 't1', array['public'])")
                .query(String.class).list()).anyMatch(s -> s.contains("<b>Watering</b>"));
    }

    @Test
    void aPersonFindsOnlyWhatTheyMayReadInTheirOwnTenant() {
        upsert("d-1", "t1", "Payroll report", "Salaries", "[\"group:finance\"]", 1);
        upsert("d-2", "t2", "Payroll report", "Salaries", "[\"public\"]", 2);
        assertThat(search("payroll", "t1", "user:ada", "public")).isEmpty();
        assertThat(search("payroll", "t1", "user:ada", "group:finance")).containsExactly("d-1");
        assertThat(search("payroll", "t2", "group:finance")).isEmpty();
    }

    @Test
    void theNewestChangeWinsAndADeleteSticks() {
        upsert("d-1", "t1", "Blue lamp", "", "[\"public\"]", 5);
        upsert("d-1", "t1", "Red lamp", "", "[\"public\"]", 3); // older, late
        assertThat(search("blue", "t1", "public")).containsExactly("d-1");
        delete("d-1", 6);
        upsert("d-1", "t1", "Blue lamp", "", "[\"public\"]", 4); // older than the delete
        assertThat(search("lamp", "t1", "public")).isEmpty();
        upsert("d-1", "t1", "Green lamp", "", "[\"public\"]", 7); // newer: back again
        assertThat(search("green", "t1", "public")).containsExactly("d-1");
    }

    @Test
    void atMostAHundredResults() {
        for (int i = 0; i < 105; i++) {
            upsert("d-" + i, "t1", "Lamp " + i, "", "[\"public\"]", i + 1);
        }
        assertThat(jdbc.sql("select count(*) from search_documents_for('lamp', 't1', array['public'], null, 1000)")
                .query(Long.class).single()).isEqualTo(100);
        assertThat(search("lamp", "t1", "public")).hasSize(20);
    }

    @Test
    void aBrokenContractGoesToDeadLetters() {
        assertThatThrownBy(() -> upsert("d-1", "t1", "x", "", "[]", 1)).isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> upsert("d-1", "t1", "x", "", "[1]", 1)).isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> upsert("bad id", "t1", "x", "", "[\"public\"]", 1))
                .isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> upserts.apply(event(DocumentUpsertedHandler.TYPE, """
                {"id":"d-1","kind":"product","tenant":"t1","title":"x","readers":["public"],"url":"javascript:alert(1)"}"""),
                new Position("t", 0, 1))).isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> upserts.apply(event(DocumentUpsertedHandler.TYPE, """
                {"id":"d-1","kind":"product","tenant":"t1","title":"x","readers":["public"],"body":"%s"}"""
                .formatted("x".repeat(DocumentUpsertedHandler.MAX_BODY + 1))), new Position("t", 0, 1)))
                .isInstanceOf(InvalidEventException.class);
        assertThat(jdbc.sql("select count(*) from search_documents").query(Long.class).single()).isZero();
    }
}
