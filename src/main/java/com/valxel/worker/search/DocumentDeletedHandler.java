package com.valxel.worker.search;

import com.valxel.worker.events.Event;
import com.valxel.worker.events.EventHandler;
import com.valxel.worker.events.Position;
import com.valxel.worker.outcomes.ProductEvents;
import java.util.Map;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/**
 * valxel.search.document.deleted.v1: {id}. Gone from the index at once; remembered (search_deleted) so
 * an older upsert arriving late can't bring it back.
 */
@Component
public class DocumentDeletedHandler implements EventHandler {

    public static final String TYPE = "valxel.search.document.deleted.v1";

    private final JdbcClient jdbc;

    public DocumentDeletedHandler(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public void apply(Event event, Position at) {
        String id = DocumentUpsertedHandler.id(event, "id");
        int removed = jdbc.sql("delete from search_documents where id = :id and source_offset < :offset")
                .param("id", id).param("offset", at.offset()).update();
        jdbc.sql("""
                        insert into search_deleted (id, source_offset) values (:id, :offset)
                        on conflict (id) do update set source_offset = greatest(search_deleted.source_offset, excluded.source_offset)""")
                .param("id", id).param("offset", at.offset()).update();
        if (removed > 0) {
            ProductEvents.record("document_removed", Map.of());
        }
    }
}
