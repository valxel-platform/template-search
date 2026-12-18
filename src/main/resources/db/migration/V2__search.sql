-- The search index (com.valxel.worker.search): one row per document, kept from events, searched with
-- PostgreSQL full text. Only search_documents_for() reads it, so every query passes the caller's
-- tenant and principals: a person finds only documents they may read.

create table search_documents (
    id            text        primary key,
    kind          text        not null,
    tenant        text        not null,
    title         text        not null,
    body          text        not null,
    readers       text[]      not null,   -- principals that may find it: users, groups or roles, as the product names them
    url           text,
    source_offset bigint      not null,   -- the newest change applied; an older one never overwrites it
    updated_at    timestamptz not null default now(),
    -- English stemming; title words weigh more than body words. Change the language here, then rebuild.
    terms         tsvector generated always as (
        setweight(to_tsvector('english', title), 'A') || setweight(to_tsvector('english', body), 'B')
    ) stored
);
create index search_documents_terms on search_documents using gin (terms);
create index search_documents_readers on search_documents using gin (readers);
create index search_documents_tenant_kind on search_documents (tenant, kind);

-- A document deleted, remembered so a late, older upsert can't bring it back.
create table search_deleted (
    id            text        primary key,
    source_offset bigint      not null
);

-- What services call, with a read-only login: the caller's tenant and principals come from its token,
-- never from the query. Best matches first; at most 100. q is a web-style query ("cat -dog", quotes).
create function search_documents_for(q text, caller_tenant text, caller_principals text[],
                                      kinds text[] default null, max_results integer default 20)
returns table (id text, kind text, title text, url text, snippet text, rank real)
language sql stable as $$
    select d.id, d.kind, d.title, d.url,
           ts_headline('english', d.body, query, 'MaxFragments=2, MaxWords=20, MinWords=5'),
           ts_rank_cd(d.terms, query)
    from search_documents d, websearch_to_tsquery('english', q) query
    where d.tenant = caller_tenant
      and d.readers && caller_principals
      and (kinds is null or d.kind = any(kinds))
      and d.terms @@ query
    order by 6 desc, d.id
    limit least(greatest(max_results, 1), 100)
$$;
