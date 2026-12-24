"""Copy existing version metadata for history candidates from the read-only main DB."""


_BASE_TEXT = "m.textMap AS t WHERE t.hash={key} AND t.lang=h.lang"
_READABLE = ("m.readable AS t JOIN m.langCode AS lc ON lc.id=h.lang "
             "WHERE t.fileName=h.lookup_key ->> 0 AND t.lang=substr(lc.codeName, 8, length(lc.codeName)-12)")


def _version_query(rows, version_column, updated=False, actual_change=False):
    relation, condition = rows.split(" WHERE ", maxsplit=1)
    if actual_change:
        condition += (" AND v.version_tag IS NOT "
                      "(SELECT version_tag FROM m.version_dim WHERE id=t.created_version_id)")
    order = "DESC" if updated else "ASC"
    return (f"(SELECT v.version_tag FROM {relation} JOIN m.version_dim AS v ON v.id=t.{version_column} "
            f"WHERE {condition} "
            f"ORDER BY COALESCE(v.version_sort_key, {'-1' if updated else '2147483647'}) {order}, v.id {order} LIMIT 1)")


def _source_versions(connection, kinds, created=None, updated=None):
    placeholders = ",".join("?" for _ in kinds)
    connection.execute(f"""
        UPDATE entry_history_latest AS h SET
            created_version={created or 'NULL'}, updated_version={updated or 'NULL'}
        WHERE kind IN ({placeholders})
    """, kinds)
    # A currently known text may have changed again after an archived entry left
    # the game. Future versions cannot describe that archived state.
    for column in ("created_version", "updated_version"):
        connection.execute(f"""
            UPDATE entry_history_latest SET {column}=NULL
            WHERE kind IN ({placeholders}) AND removed_version IS NOT NULL
                  AND {column} IS NOT NULL
                  AND ((CAST({column} AS INTEGER) * 100 + CAST(substr({column}, instr({column},'.')+1) AS INTEGER))
                       > (CAST(removed_version AS INTEGER) * 100 + CAST(substr(removed_version, instr(removed_version,'.')+1) AS INTEGER)))
        """, kinds)


def reuse_main_versions(connection, runtime):
    connection.execute("ATTACH DATABASE ? AS m", (runtime.resolve().as_uri() + "?mode=ro",))
    try:
        schemas = {name: {row[1] for row in connection.execute(f"PRAGMA m.table_info({name})")}
                   for name in ("version_dim", "textMap", "readable", "langCode", "subtitle",
                                "quest", "quest_version", "npc", "dialogue", "text_source_entity")}
        if not {"id", "version_tag", "version_sort_key"} <= schemas["version_dim"]:
            return
        text_versions = {"hash", "lang", "created_version_id", "updated_version_id"} <= schemas["textMap"]
        direct = []
        if text_versions:
            direct.extend(((('textmap',), _BASE_TEXT.format(key="h.lookup_key ->> 0")),
                           (('voice', 'story'), _BASE_TEXT.format(key="h.lookup_key ->> 1"))))
        if ({"fileName", "lang", "created_version_id", "updated_version_id"} <= schemas["readable"]
                and {"id", "codeName"} <= schemas["langCode"]):
            direct.append((("readable",), _READABLE))
        if {"subtitleKey", "lang", "created_version_id", "updated_version_id"} <= schemas["subtitle"]:
            direct.append((("subtitle",), "m.subtitle AS t WHERE t.subtitleKey=h.lookup_key ->> 0 AND t.lang=h.lang"))
        with connection:
            for kinds, rows in direct:
                _source_versions(connection, kinds, _version_query(rows, "created_version_id"),
                                 _version_query(rows, "updated_version_id", updated=True))

            if {"questId", "created_version_id"} <= schemas["quest"]:
                created = _version_query("m.quest AS t WHERE t.questId=h.lookup_key ->> 0", "created_version_id")
                updated = None
                if {"questId", "lang", "updated_version_id"} <= schemas["quest_version"]:
                    updated = _version_query("m.quest_version AS t WHERE t.questId=h.lookup_key ->> 0 AND t.lang=h.lang",
                                             "updated_version_id", updated=True)
                _source_versions(connection, ("quest",), created, updated)

            has_dialogue = text_versions and {"textHash", "talkId", "coopQuestId", "dialogueId", "talkerId", "talkerType"} <= schemas["dialogue"]
            dialogue = "m.dialogue AS d JOIN m.textMap AS t ON t.hash=d.textHash AND t.lang=h.lang WHERE "
            if {"npcId", "created_version_id"} <= schemas["npc"]:
                created = _version_query("m.npc AS t WHERE t.npcId=h.lookup_key ->> 0", "created_version_id")
                updated = _version_query(dialogue + "d.talkerType='TALK_ROLE_NPC' AND d.talkerId=h.lookup_key ->> 0",
                                         "updated_version_id", updated=True) if has_dialogue else None
                _source_versions(connection, ("npc",), created, updated)
            if has_dialogue:
                group = dialogue + "d.talkId=h.lookup_key ->> 0 AND d.coopQuestId IS (h.lookup_key ->> 1)"
                fallback = dialogue + "d.dialogueId=h.lookup_key ->> 2"
                created = f"CASE WHEN h.lookup_key ->> 2 IS NULL THEN {_version_query(group, 'created_version_id')} "
                created += f"ELSE {_version_query(fallback, 'created_version_id')} END"
                updated = f"CASE WHEN h.lookup_key ->> 2 IS NULL THEN {_version_query(group, 'updated_version_id', updated=True)} "
                updated += f"ELSE {_version_query(fallback, 'updated_version_id', updated=True)} END"
                _source_versions(connection, ("npc_dialogue",), created, updated)

            if {"source_type_code", "entity_id", "created_version_id"} <= schemas["text_source_entity"]:
                entity = "e.source_type_code=h.lookup_key ->> 0 AND e.entity_id=h.lookup_key ->> 1"
                created = _version_query("m.text_source_entity AS t WHERE " + entity.replace("e.", "t."),
                                         "created_version_id")
                updated = None
                if text_versions and {"text_hash", "title_hash"} <= schemas["text_source_entity"]:
                    text_rows = ("m.text_source_entity AS e JOIN m.textMap AS t "
                                 "ON t.hash IN (e.text_hash, e.title_hash) AND t.lang=h.lang WHERE " + entity)
                    created = f"COALESCE({created}, {_version_query(text_rows, 'created_version_id')})"
                    updated = _version_query(text_rows, "updated_version_id", updated=True, actual_change=True)
                _source_versions(connection, ("catalog",), created, updated)
    finally:
        connection.execute("DETACH DATABASE m")
