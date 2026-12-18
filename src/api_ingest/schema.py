"""Record validation and schema drift.

Two different problems, handled differently on purpose.

A record that violates the contract (a required field missing, an amount that
is not a number) is quarantined: it is not usable, and dropping it silently
would hide a source problem.

A record whose *shape* changed (a field appeared, a field disappeared) is still
usable. Drift is reported, and the run continues. Failing the job because the
vendor added a column would make the pipeline the reason nobody gets data.
"""

import numbers

REQUIRED_FIELDS = ("order_id", "customer_id", "amount", "updated_at")


def validate(record):
    """Return a list of human-readable violations; empty means valid."""
    problems = []
    for field in REQUIRED_FIELDS:
        if field not in record:
            problems.append(f"missing_{field}")
        elif record[field] is None:
            problems.append(f"null_{field}")
    amount = record.get("amount")
    if amount is not None and not isinstance(amount, numbers.Number):
        problems.append("amount_not_numeric")
    return problems


def drift(record_fields, known_fields):
    """Compare this record's fields with the shape established by earlier ones."""
    if not known_fields:
        return set(), set()
    present = set(record_fields)
    known = set(known_fields)
    return present - known, known - present
