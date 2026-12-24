import json

import pytest

from dbBuild import voiceItemImport
from dbBuild.entry_history_legacy import extract_talk, readable_excel, readable_quest, readable_voice
from dbBuild.genshin_data_core.quest import GTS_QUEST_PARSER

ROW = (11, 900, "1005", "TALK_ROLE_NPC")


def _line(line_id, role, text, type_key="type", id_key="_id"):
    return {line_id: 11, role: {type_key: "TALK_ROLE_NPC", id_key: "1005"}, text: 900}


@pytest.mark.parametrize("talk", [
    {"talkId": 5, "type": "FREE", "dialogList": [_line("id", "talkRole", "talkContentTextMapHash", "_type")]},
    {"PBAEPDPNKEJ": 5, "OMNDEBJIOCP": "FREE",
     "KJNKFMPAGAA": [_line("JOLEJEFDNJJ", "IFAOOKCBDGD", "EMKCOIBADBJ", "_type")]},
    {"FEOACBMDCKJ": 5, "JNMCHAGDLOL": "FREE", "AAOAAFLLOJI": [
        {"CCFPGAKINNB": 11, "HJLEMJIGNFE": {"type": "TALK_ROLE_NPC", "id": "1005"}, "BDOKCLNNDGN": 900}]},
    {"talkId": 5, "damageRatio": "NARRATOR", "dialogList": [_line("id", "talkRole", "talkContentTextMapHash")]},
    {"PDFCHAAMEHA": 5, "AFKIEPNELHE": "NARRATOR",
     "IKCBIFLCCOH": [_line("FJIMHCGKKPJ", "BCBFGKALICJ", "DBIHEJMJCMK", "_type")]},
], ids=["2.7", "3.8", "4.3", "4.6", "6.2"])
def test_talks_of_older_releases_are_readable(talk):
    _rank, talk_id, rows = extract_talk(talk)
    assert (talk_id, rows) == (5, [ROW])


@pytest.mark.parametrize("quest, swapped", [
    ({"id": 1, "title": 2, "descTextMapHash": 3, "chapterId": 4, "talks": [{"id": 5}]}, False),
    ({"JOLEJEFDNJJ": 1, "OOPHEFKEDIO": 2, "JIHEILBABBF": 3, "ELDHIICIOEO": 4, "DMIMNILOLKP": [{"JOLEJEFDNJJ": 5}]}, False),
    ({"CCFPGAKINNB": 1, "HLAINHJACPJ": 2, "CJBHOPEAEPN": 3, "FLCLAPBOOHF": 4, "PCNNNPLAEAI": [{"CCFPGAKINNB": 5}]}, False),
    ({"id": 1, "descTextMapHash": 2, "EKEKACCODOE": 3, "chapterId": 4, "talks": [{"id": 5}]}, True),
    ({"FJIMHCGKKPJ": 1, "HMPOGBDMBOK": 2, "DLPKBOPINEE": 3, "NKEKKINIKEB": 4, "ODOCBCAGDJA": 9,
      "DCHHEHNNEOO": [{"FJIMHCGKKPJ": 5}]}, False),
    ({"GMOMCKNPBGE": 1, "ALLMCLJBBDM": 2, "JDFENJAFCPF": 3, "DMKHKJJFOAA": 4, "JILHIMLENJK": 9,
      "CIAOBJHFJJM": [{"GMOMCKNPBGE": 5}]}, False),
    ({"ANKFNLMKOII": 1, "OCCBMCOGDOO": 2, "BMEACBBPBGK": 3, "HONEAMECBEN": 4, "JBDLGLCIOHM": 9,
      "GDDPNNHLGBL": [{"ANKFNLMKOII": 8}], "OBPMJEILMMK": [{"ANKFNLMKOII": 5}]}, False),
    ({"OIFGMOHKPOI": 1, "LKAHEACOLML": 2, "OANENPOPCFO": 3, "BEADANLODNC": 4, "CKMCPKCGFKC": 9,
      "PFALHAKIILD": [{"OIFGMOHKPOI": 8}], "OJACLOOEAMG": [{"OIFGMOHKPOI": 5}]}, False),
], ids=["2.6", "3.8", "4.3", "5.0", "6.2", "6.6", "6.7", "7.0"])
def test_quests_of_older_releases_are_readable(quest, swapped):
    quest = readable_quest(quest, title_in_description=swapped)
    assert tuple(GTS_QUEST_PARSER.extract_quest_row(quest)) == (1, 2, 4)
    assert quest["descTextMapHash"] == 3
    assert GTS_QUEST_PARSER.extract_quest_talk_ids(quest) == [5]


def test_quest_without_a_title_keeps_its_description():
    assert readable_quest({"id": 1, "descTextMapHash": 3}) == {"id": 1, "descTextMapHash": 3}


@pytest.mark.parametrize("row", [
    {"Guid": "g", "GameTrigger": "Fetter", "NCOPBDIOEGO": 2008,
     "SourceNames": [{"sourceFileName": "a.wem", "avatarName": "Switch_diluc"}]},
    {"KEBCLFHHMDH": "g", "KMMBCJDNDNM": "Fetter", "JAOANONPLDI": 2008,
     "EDNNCHGNMHO": [{"EEFLLCGNDCG": "a.wem", "PNKIOAECEOB": "Switch_diluc"}]},
    {"AIFHPAAHJOC": "g", "PKPBCKFKHEE": "Fetter", "MHDDLMLPIBB": 2008,
     "BOICINMJKCP": [{"IKNGALOCDCK": "a.wem", "NMAENMONCGJ": "Switch_diluc"}]},
], ids=["2.7", "3.8", "7.0"])
def test_voice_items_of_older_releases_are_readable(row):
    item = voiceItemImport._normalize_voice_item_content(readable_voice(row))
    source, = item["source_list"]
    assert (item["entry_type"], item["entry_id"]) == ("fetter", 2008)
    assert voiceItemImport._extract_voice_path(source, item["voice_path_keys"]) == "a.wem"
    assert voiceItemImport._extract_avatar_name(source, item["avatar_name_keys"]) == "Switch_diluc"


def test_capitalized_excel_fields_keep_their_position():
    raw = b'[\n  {"Id": 1, "NameTextMapHash": 2, "ABCDEFGHIJK": "Id: \\"Name\\""}\n]'
    readable = readable_excel(raw)
    assert len(readable) == len(raw)
    assert json.loads(readable) == [{"id": 1, "nameTextMapHash": 2, "ABCDEFGHIJK": 'Id: "Name"'}]
