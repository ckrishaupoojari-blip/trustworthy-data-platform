"""Loads a YAML data contract and validates one record against it."""
import yaml

_TYPES = {
    "integer": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "number": lambda v: isinstance(v, (int, float)) and not isinstance(v, bool),
    "string": lambda v: isinstance(v, str),
}


def load_contract(path):
    with open(path) as f:
        return yaml.safe_load(f)


def validate(record, contract):
    """Return a list of violation strings. Empty list = record is valid."""
    errors = []
    fields = contract["fields"]
    for name, rule in fields.items():
        if name not in record:
            errors.append(f"missing_field:{name}")
            continue
        value = record[name]
        if value is None:
            if rule.get("required"):
                errors.append(f"null_value:{name}")
            continue
        if not _TYPES[rule["type"]](value):
            errors.append(f"wrong_type:{name}")
            continue
        if "min" in rule and value < rule["min"]:
            errors.append(f"below_min:{name}")
        if "allowed" in rule and value not in rule["allowed"]:
            errors.append(f"not_allowed:{name}")
    for name in record:
        if name not in fields:
            errors.append(f"unexpected_field:{name}")
    return errors
