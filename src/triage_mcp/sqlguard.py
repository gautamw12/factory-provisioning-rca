import re

READ_ONLY_VERBS = {"select", "with", "explain", "show", "values", "table"}
COMMENTS = re.compile(r"--[^\n]*|/\*.*?\*/", re.S)


class RejectedQuery(ValueError):
    pass


def read_only_statement(sql: str) -> str:
    statement = COMMENTS.sub(" ", sql).strip().rstrip(";").strip()
    if not statement:
        raise RejectedQuery("query is empty")
    if ";" in statement:
        raise RejectedQuery("only one statement per call is allowed")
    verb = statement.split(None, 1)[0].lower()
    if verb not in READ_ONLY_VERBS:
        raise RejectedQuery(
            f"{verb.upper()} is not allowed here; this connection is read-only "
            f"and accepts {', '.join(sorted(v.upper() for v in READ_ONLY_VERBS))}"
        )
    return statement
