"""Read one data version's rows through Trino and prepare them the way training did."""

from datetime import datetime

TRAINING_TABLE = "iceberg.ml.training_data"


def snapshot_rows(snapshot_id: str, start: str, end: str, *, host: str = "localhost", port: int = 18082):
    import pandas as pd
    import trino

    # Parsing first means only real dates and a real number reach the SQL text.
    first = datetime.fromisoformat(start).strftime("%Y-%m-%d %H:%M:%S")
    last = datetime.fromisoformat(end).strftime("%Y-%m-%d %H:%M:%S")
    query = (
        f"SELECT * FROM {TRAINING_TABLE} FOR VERSION AS OF {int(snapshot_id)} "
        f"WHERE event_timestamp >= TIMESTAMP '{first}' "
        f"AND event_timestamp < TIMESTAMP '{last}'"
    )

    connection = trino.dbapi.connect(host=host, port=port, user="fraudstream", catalog="iceberg")
    try:
        cursor = connection.cursor()
        cursor.execute(query)
        rows = cursor.fetchall()
        columns = [column[0] for column in cursor.description]
    finally:
        connection.close()

    frame = pd.DataFrame(rows, columns=columns)
    frame["event_timestamp"] = pd.to_datetime(frame["event_timestamp"], utc=True)
    return frame


def prepared_rows(
    snapshot_id: str, start: str, end: str, *, host: str = "localhost", port: int = 18082
):
    from fraudstream_ml.dataset import BATCH_FEATURE_VIEWS
    from fraudstream_ml.features import prepare_features

    rows = snapshot_rows(snapshot_id, start, end, host=host, port=port)
    views = tuple(
        view for view, columns in BATCH_FEATURE_VIEWS.items()
        if any(name in rows.columns for name in columns)
    )
    if not views:
        raise ValueError(f"snapshot {snapshot_id} has no known feature view columns")
    prepared, names = prepare_features(rows, feature_views=views)
    return prepared[names].astype(float), names
