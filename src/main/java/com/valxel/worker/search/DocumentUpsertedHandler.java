package com.valxel.worker.search;

import com.valxel.worker.events.Event;
import com.valxel.worker.events.EventHandler;
import com.valxel.worker.events.InvalidEventException;
import com.valxel.worker.events.Position;
import com.valxel.worker.outcomes.ProductEvents;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;
import tools.jackson.databind.JsonNode;

/**
 * valxel.search.document.upserted.v1: {id, kind, tenant, title, body, readers, url}. The document as
 * it is now replaces what the index had. Producers key it by document id, so one document's changes
 * arrive in order; an older change (a lower offset) never overwrites a newer one or undoes a delete.
 */
@Component
public class DocumentUpsertedHandler implements EventHandler {

    public static final String TYPE = "valxel.search.document.upserted.v1";
    static final Pattern ID = Pattern.compile("[A-Za-z0-9][A-Za-z0-9._:/-]{0,255}");
    static final int MAX_BODY = 100_000;
    static final int MAX_READERS = 200;

    private final JdbcClient jdbc;

    public DocumentUpsertedHandler(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public String type() {
        return TYPE;
    }

    @Override
    public void apply(Event event, Position at) {
        String id = id(event, "id");
        String body = event.data().path("body").isString() ? event.data().path("body").asString() : "";
        if (body.length() > MAX_BODY) {
            throw new InvalidEventException(TYPE + " needs data.body under " + MAX_BODY + " characters");
        }
        String url = event.data().path("url").isString() ? event.data().path("url").asString() : null;
        if (url != null && !url.startsWith("/") && !url.startsWith("https://")) {
            throw new InvalidEventException(TYPE + " needs data.url as a path or an https URL");
        }
        int changed = jdbc.sql("""
                        insert into search_documents (id, kind, tenant, title, body, readers, url, source_offset)
                        select :id, :kind, :tenant, :title, :body, :readers, :url, :offset
                        where not exists (select 1 from search_deleted where id = :id and source_offset > :offset)
                        on conflict (id) do update set
                            kind = excluded.kind, tenant = excluded.tenant, title = excluded.title,
                            body = excluded.body, readers = excluded.readers, url = excluded.url,
                            source_offset = excluded.source_offset, updated_at = now()
                        where search_documents.source_offset < excluded.source_offset""")
                .param("id", id)
                .param("kind", id(event, "kind"))
                .param("tenant", id(event, "tenant"))
                .param("title", event.dataText("title"))
                .param("body", body)
                .param("readers", readers(event).toArray(String[]::new))
                .param("url", url)
                .param("offset", at.offset())
                .update();
        if (changed > 0) {
            jdbc.sql("delete from search_deleted where id = :id").param("id", id).update();
            ProductEvents.record("document_indexed", Map.of());
        }
    }

    static String id(Event event, String field) {
        String v = event.dataText(field);
        if (!ID.matcher(v).matches()) {
            throw new InvalidEventException(event.type() + " needs data." + field + " as an id");
        }
        return v;
    }

    /** Who may find it: at least one principal, or nobody could. */
    static List<String> readers(Event event) {
        JsonNode node = event.data().path("readers");
        if (!node.isArray() || node.isEmpty() || node.size() > MAX_READERS) {
            throw new InvalidEventException(TYPE + " needs data.readers: 1 to " + MAX_READERS + " principals");
        }
        List<String> out = new ArrayList<>();
        for (JsonNode r : node) {
            if (!r.isString() || r.asString().isBlank()) {
                throw new InvalidEventException(TYPE + " needs data.readers as principals (strings)");
            }
            out.add(r.asString());
        }
        return out;
    }
}
