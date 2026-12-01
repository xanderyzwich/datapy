"""The one exception type datapy raises."""


class DatapyError(Exception):
    """Raised for any problem with a statement or the file it queries.

    Catch this one type to handle a missing or malformed file, an invalid
    statement, or a statement that is not a `select`.
    """
