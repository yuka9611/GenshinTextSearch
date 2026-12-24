"""Read the source layouts of older releases while building the history index.

Many releases shipped with renamed or obfuscated field names. The importers only
need the current layout and deliberately skip leftovers of old ones, but a
history compares every release with the next: an unreadable side would look like
thousands of updates, or hide real ones. Each mapping below was derived by
matching the values of the same files or GUIDs in neighbouring releases.
"""

from __future__ import annotations

import re
from typing import Any

# 3.8 Quest and Talk objects.
_NAMES_38 = {
    "JOLEJEFDNJJ": "id", "OOPHEFKEDIO": "titleTextMapHash", "JIHEILBABBF": "descTextMapHash",
    "ELDHIICIOEO": "chapterId", "ILCLLODLLLG": "series", "PJNIIAADAAO": "luaPath",
    "MPBNEILAFCB": "subQuests", "ILPBLDDCLDB": "subId", "IEFDCPGFPFP": "mainId", "EPAEFJJNLEP": "order",
    "HIAGKCJOPLC": "stepDescTextMapHash", "JCHNHPHNFPP": "finishCond", "OMNDEBJIOCP": "type",
    "OHDDPLPMHKE": "param", "DMIMNILOLKP": "talks", "CGMHJIBLJEE": "beginWay", "MNPHAFOHNML": "beginCond",
    "FBALOFKGJKN": "initDialog", "DFOGMKICPEF": "npcId", "GLABOIDHFKF": "questId",
    "PBAEPDPNKEJ": "talkId", "KJNKFMPAGAA": "dialogList", "IFAOOKCBDGD": "talkRole",
    "EMKCOIBADBJ": "talkContentTextMapHash", "CLMNEDLMAJL": "nextDialogs",
    "_type": "type", "_param": "param",
}
_NAMES_62_TALK = {
    "PDFCHAAMEHA": "talkId", "AFKIEPNELHE": "type", "IKCBIFLCCOH": "dialogList",
    "FJIMHCGKKPJ": "id", "BCBFGKALICJ": "talkRole", "DBIHEJMJCMK": "talkContentTextMapHash", "_type": "type",
}
# Some 4.3 and 4.4 Quest objects.
_NAMES_43_QUEST = {
    "CCFPGAKINNB": "id", "HLAINHJACPJ": "titleTextMapHash", "CJBHOPEAEPN": "descTextMapHash",
    "FLCLAPBOOHF": "chapterId", "KBPAAIICBFE": "luaPath", "JNMCHAGDLOL": "type", "POJOCEPJPAL": "subQuests",
    "OHGOECEBPJM": "subId", "PCNNNPLAEAI": "talks",
}
# Description hash of a quest, 5.0 to 5.2 and 6.2 to 7.0. The shared parser covers the other fields.
_QUEST_DESCRIPTION_KEYS = (
    "EKEKACCODOE", "JKNEDINACJJ", "JOAOAGABJJI",
    "DLPKBOPINEE", "CBBBCAKOFGO", "OCMKKHHNKJO", "AJGGCMPLKHK", "JDFENJAFCPF", "BMEACBBPBGK", "OANENPOPCFO",
)
# trigger key: (guid, trigger argument, sources, file name, avatar name)
_VOICE_KEYS = {
    "KMMBCJDNDNM": ("KEBCLFHHMDH", "JAOANONPLDI", "EDNNCHGNMHO", "EEFLLCGNDCG", "PNKIOAECEOB"),  # 3.8
    "BEHKGKMMAPD": ("HLGGFCENLPA", "FFDHLEAFBLM", "EIKJKDICKMJ", "HLGOMILNFNK", "KAGFOFEDGIA"),  # 4.3
    "BFKCDJLLGNJ": ("JFNDAOJCHPO", "FMHLBONJKPJ", "OFEEIPOMNKD", "CBGLAJNLFCB", "GJMDHCLJGHH"),  # 4.3
    "HPIPCKOOMLL": ("NDLOFEPMEMO", "HEKJMGHIJBM", "JKHGLBHOKIC", "BJDAJEKPCFP", "KGGCAGIIDLE"),  # 6.2
    "KICAJHAAJMH": ("FGIDILJCIHE", "BBHPPDMPJFF", "LANPKDLFAEG", "CGDCGMHJCIF", "KGAEFMOHJND"),  # 6.6
    "IEIJJNGJDID": ("HJJEOONCGKA", "BNCPBCFLDNL", "BCNMCOBNGJB", "KFPDDPCDHJO", "EJMKFHMEMJA"),  # 6.7
    "PKPBCKFKHEE": ("AIFHPAAHJOC", "MHDDLMLPIBB", "BOICINMJKCP", "IKNGALOCDCK", "NMAENMONCGJ"),  # 7.0
}
# Chapter of a quest: (real key, look-alike key that the shared parser may read).
_QUEST_CHAPTER_KEYS = (
    ("NKEKKINIKEB", "ODOCBCAGDJA"),  # 6.2
    ("DMKHKJJFOAA", "JILHIMLENJK"),  # 6.6
    ("HONEAMECBEN", "JBDLGLCIOHM"),  # 6.7
    ("BEADANLODNC", "CKMCPKCGFKC"),  # 7.0
)
# Localization ids of a readable's content; 7.2 and later are covered by the shared helper.
_DOCUMENT_CONTENT_KEYS = (
    "contentLocalizedId",  # to 4.1 (one id), 4.6 to 4.8
    "HJGOCFKEBEJ", "EFEDEFGPILO", "BGHPCELANCJ", "OAAKDPCEFIK",  # 4.2 to 4.5
    "NIGIKKNDIEN",  # 7.1
)
_PASCAL_KEY_RE = re.compile(rb'"([A-Z])(?=[A-Za-z0-9_]*[a-z][A-Za-z0-9_]*"\s*:)')


def _rename(value: Any, names: dict[str, str]) -> Any:
    if isinstance(value, dict):
        return {names.get(key, key): _rename(item, names) for key, item in value.items()}
    if isinstance(value, list):
        return [_rename(item, names) for item in value]
    return value


def readable_excel(raw: bytes) -> bytes:
    """Lower the first letter of field names, as releases before 2.6 capitalized it.

    Lines and byte offsets stay the same, so Git line ranges still apply.
    """
    return _PASCAL_KEY_RE.sub(lambda match: b'"' + match.group(1).lower(), raw)


def document_localization_ids(row: dict[str, Any]) -> list:
    from localization_utils import get_document_localization_ids

    for key in _DOCUMENT_CONTENT_KEYS:
        if row.get(key):
            return row[key] if isinstance(row[key], list) else [row[key]]
    values = get_document_localization_ids(row, [])
    return values if isinstance(values, list) else []


def readable_quest(obj: Any, *, title_in_description: bool = False) -> Any:
    """Translate a Quest object; 5.0 and 5.2 stored titles as ``descTextMapHash``."""
    if not isinstance(obj, dict):
        return obj
    if "JOLEJEFDNJJ" in obj:
        return _rename(obj, _NAMES_38)
    if "CCFPGAKINNB" in obj:
        return _rename(obj, _NAMES_43_QUEST)
    result = dict(obj)
    if "titleTextMapHash" not in obj and "id" in obj:
        if "title" in obj:  # 2.6
            result["titleTextMapHash"] = obj["title"]
        elif title_in_description and "descTextMapHash" in obj:
            result["titleTextMapHash"] = result.pop("descTextMapHash")
    if "descTextMapHash" not in result:
        for key in _QUEST_DESCRIPTION_KEYS:
            if key in obj:
                result["descTextMapHash"] = obj[key]
                break
    for chapter, look_alike in _QUEST_CHAPTER_KEYS:
        if chapter in obj or look_alike in obj:
            result[look_alike] = obj.get(chapter)
            break
    for talks, dialogues in (("OBPMJEILMMK", "GDDPNNHLGBL"), ("OJACLOOEAMG", "PFALHAKIILD")):  # 6.7, 7.0
        if talks in obj:
            result.pop(dialogues, None)  # lines of a talk, not talks
    # The embedded talks of 6.2 and 6.6 are not where the shared parser looks.
    if "FJIMHCGKKPJ" in obj:
        result["DCHHEHNNEOO"] = [{"id": row.get("FJIMHCGKKPJ")} for row in obj.get("DCHHEHNNEOO") or ()]
    elif "GMOMCKNPBGE" in obj:
        result["EOHJIHHMBAN"] = [row.get("GMOMCKNPBGE") for row in obj.get("CIAOBJHFJJM") or ()]
    return result


def extract_talk(obj: Any):
    """Like the shared Talk parser, plus the layouts it skips on purpose.

    Leftover files in a skipped layout rank below every layout the parser knows.
    """
    from genshin_data_core.talk import extract_talk_dialogue_payload_with_schema

    if isinstance(obj, dict) and isinstance(obj.get("dialogList"), list) and any(
        isinstance(row, dict) and "_type" in (row.get("talkRole") or ()) for row in obj["dialogList"]
    ):
        obj = _rename(obj, {"_type": "type"})  # 2.7 to 3.3
    parsed = extract_talk_dialogue_payload_with_schema(obj)
    if parsed is not None or not isinstance(obj, dict):
        return parsed
    if "talkId" in obj and "damageRatio" in obj and isinstance(obj.get("dialogList"), list):
        # 4.6 to 6.1 called the ordinary "type" field "damageRatio".
        return extract_talk_dialogue_payload_with_schema(
            {key: value for key, value in obj.items() if key != "damageRatio"}
        )
    if "FEOACBMDCKJ" in obj and "AAOAAFLLOJI" in obj:  # 4.3 and 4.4
        return extract_talk_dialogue_payload_with_schema(
            {key: value for key, value in obj.items() if key != "JNMCHAGDLOL"}
        )
    for names, talk_key, rank in ((_NAMES_62_TALK, "PDFCHAAMEHA", 9), (_NAMES_38, "PBAEPDPNKEJ", 10)):
        if talk_key in obj:
            parsed = extract_talk_dialogue_payload_with_schema(_rename(obj, names))
            return parsed and (rank, *parsed[1:])
    return None


def readable_voice(row: Any) -> Any:
    if not isinstance(row, dict):
        return row
    if "GameTrigger" in row and "NCOPBDIOEGO" in row:  # 2.7 to 3.3
        return {**row, "gameTriggerArgs": row["NCOPBDIOEGO"]}
    for trigger, (guid, argument, sources, file_name, avatar) in _VOICE_KEYS.items():
        if trigger in row:
            return {
                "guid": row.get(guid), "gameTrigger": row[trigger], "gameTriggerArgs": row.get(argument),
                "sourceNames": [
                    {"sourceFileName": source.get(file_name), "avatarName": source.get(avatar)}
                    for source in row.get(sources) or () if isinstance(source, dict)
                ],
            }
    return row
