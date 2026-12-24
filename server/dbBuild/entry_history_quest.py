"""Attach ordered, source-scoped dialogue references to a quest snapshot."""


def enrich_quest_from_talks(quest_state, talks_by_id):
    coop_id = quest_state.get("coopQuestId") or 0
    dialogues = []
    hashes = dict.fromkeys(quest_state.get("textHashes", ()))
    npc_ids = set(quest_state.get("npcIds", ()))
    speaker_hashes = set(quest_state.get("speakerHashes", ()))
    speaker_labels = set(quest_state.get("speakerLabels", ()))

    for talk_id in sorted(set(quest_state.get("talkIds", ()))):
        for talk in talks_by_id.get(talk_id, ()):
            if (talk.get("coopQuestId") or 0) != coop_id:
                continue
            npc_ids.update(talk.get("npcIds", ()))
            speaker_hashes.update(talk.get("speakerHashes", ()))
            speaker_labels.update(talk.get("speakerLabels", ()))
            for line in sorted(talk.get("dialogues", ()), key=lambda item: item.get("dialogueId") or 0):
                if not line.get("textHash"):
                    continue
                dialogues.append({**line, "talkId": talk_id, "coopQuestId": coop_id or None})
                hashes[line["textHash"]] = None

    return {
        **quest_state,
        "dialogues": dialogues,
        "textHashes": list(hashes),
        "npcIds": sorted(npc_ids),
        "speakerHashes": sorted(speaker_hashes),
        "speakerLabels": sorted(speaker_labels),
    }
