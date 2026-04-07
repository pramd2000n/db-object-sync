from datetime import datetime


def to_int(value):
    if value is None or str(value).strip() == "":
        return None
    return int(value)


def to_string(value, max_length=None):
    if value is None:
        return None

    text = str(value).strip()

    if text == "":
        return None

    if max_length is not None and len(text) > max_length:
        return text[:max_length]

    return text


def to_datetime(value):
    if value is None or value == "":
        return None

    if isinstance(value, datetime):
        return value

    return datetime.fromisoformat(str(value))


def transform_value(value, target_type: str):
    target_type_upper = target_type.upper().strip()

    if target_type_upper.startswith("INT"):
        return to_int(value)

    if target_type_upper.startswith("TINYINT"):
        return to_int(value)

    if target_type_upper.startswith("BIT"):
        return to_int(value)

    if target_type_upper.startswith("VARCHAR") or target_type_upper.startswith("NVARCHAR"):
        length = None
        if "(" in target_type_upper and ")" in target_type_upper:
            length_str = target_type_upper.split("(")[1].split(")")[0].strip()

            if length_str != "MAX":
                length = int(length_str)

        return to_string(value, length)

    if target_type_upper.startswith("DATETIME"):
        return to_datetime(value)

    return value