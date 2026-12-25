"""Shared Beyond Hall field aliases."""

from __future__ import annotations

from typing import Any, Optional


def extract_first_int(row: Any, *keys: str) -> Optional[int]:
    if not isinstance(row, dict):
        return None
    for key in keys:
        value = row.get(key)
        if isinstance(value, int):
            return value
    return None


def extract_first_str(row: Any, *keys: str) -> str:
    if not isinstance(row, dict):
        return ""
    for key in keys:
        value = row.get(key)
        if isinstance(value, str):
            return value
    return ""


def get_hall_style_id(row: Any) -> Optional[int]:
    return extract_first_int(
        row,
        "NFPADKKBBEC",  # 7.3
        "PJCJILOJOFF",  # 7.2
        "OANKFNDIFGE",
        "NMEDGNKECLH",
        "COGKFPLDLLL",
        "DCOBMNILGJL",
        "OCHDBIAAHIO",
        "CKIGKAIIFFI",
    )


def get_hall_facility_style_id(row: Any) -> Optional[int]:
    if not isinstance(row, dict):
        return None
    for key in (
        "KBPCKALBLNJ",  # 7.3; DMEFAPONCIL is a distinct facility field
        "GIHBGKOICBD",  # 7.2; AKGIGJGJJAK is a distinct facility field
        "GCABMKJNPCK",
        "ELPPMBJMBIO",
        "OJGEAGGJALA",
        "DGBOKBNOJKE",
        "LGGBFCPPBBJ",
        "OEFKFFGKKKP",
        "DOPFMOKHIIC",
        "JPGMJHBCOGK",
        "FEIJJDIAHFJ",
        "KJJPGPAKCIF",
        "BBLFLDMDBNJ",
    ):
        value = row.get(key)
        if isinstance(value, int) and value > 0:
            return value
    return None


def _first_positive_int(row: Any, *keys: str) -> Optional[int]:
    if not isinstance(row, dict):
        return None
    for key in keys:
        value = row.get(key)
        if isinstance(value, int) and value > 0:
            return value
    return None


def get_hall_facility_theme_id(row: Any) -> Optional[int]:
    """Return the hall style a facility belongs to; every facility has one."""
    return _first_positive_int(
        row,
        "DMEFAPONCIL",  # 7.3
        "AKGIGJGJJAK",  # 7.2
        "IAPODIMHILF",  # 7.1
        "ELPPMBJMBIO",  # 7.0
        "BBLFLDMDBNJ",  # 6.7
        "KJJPGPAKCIF",  # 6.6
        "DGBOKBNOJKE",  # 6.5
        "LGGBFCPPBBJ",  # 6.4
        "HGBNOMNFEKC",  # 6.3
        "LHBJDJJGDFL",  # 6.2
        "JPGMJHBCOGK",  # 6.1
    )


def get_hall_facility_bundled_style_id(row: Any) -> Optional[int]:
    """Return the hall style whose template includes the facility, else ``None``."""
    return _first_positive_int(
        row,
        "KBPCKALBLNJ",  # 7.3
        "GIHBGKOICBD",  # 7.2
        "GCABMKJNPCK",  # 7.1
        "EDMJEKMELJB",  # 7.0
        "PGCENNJPFHJ",  # 6.7
        "FEIJJDIAHFJ",  # 6.6
        "OJGEAGGJALA",  # 6.5
        "OEFKFFGKKKP",  # 6.4
        "GBBPLNNBIIG",  # 6.3
        "FLDFMHAIOJG",  # 6.2
        "DOPFMOKHIIC",  # 6.1
    )


def get_hall_name_text_hash(row: Any) -> Optional[int]:
    return extract_first_int(
        row,
        "CIOKMIHOKIN",  # 7.3
        "FBMNAICIKLB",  # 7.2
        "NOBNAHLBFEG",
        "MDCHMLFLPID",
        "LDCAAIEKMOE",
        "KMMKMJLOFGC",
        "CAMAHAEKAIH",
        "AOGCNHLHJMJ",
    )


def get_hall_desc_text_hash(row: Any) -> Optional[int]:
    return extract_first_int(
        row,
        "JENEADLCDEP",  # 7.3
        "NDGJCBJKAAG",  # 7.2
        "HOCAJGPPDII",
        "JMPHKBBFCDB",
        "BPKNEMEJEPF",
        "DKBHBHOOGAP",
        "PEODHMPDKNF",
        "PPOAOFDNLDJ",
    )


def is_public_hall(row: Any) -> bool:
    return extract_first_str(
        row,
        "HLAJBBDKPCI",  # 7.3
        "AEMBLHDJNHM",  # 7.2
        "DFIKEPIFLPG",
        "AAJDEFOOIKH",
        "PEMNJBEBBOG",
        "BMIILBDKBIO",
        "KMDBAGPDKNG",
        "BNKLMBACEDF",
    ) == "BEYOND_HALL_PUBLIC"
