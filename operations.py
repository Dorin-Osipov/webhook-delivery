"""Read-only queue views shared by SQLite and PostgreSQL."""


def metrics(db):
    row = db.execute("""
        SELECT COUNT(*) FILTER (WHERE state='pending') AS pending,
               COUNT(*) FILTER (WHERE state='delivered') AS delivered,
               COUNT(*) FILTER (WHERE state='failed') AS failed,
               (SELECT COUNT(*) FROM attempts) AS attempts,
               (SELECT COUNT(*) FROM replays) AS replays
        FROM events
    """).fetchone()
    return dict(row)


def failures(db):
    rows = db.execute("""
        SELECT e.id, a.number AS attempt, a.status, a.error, a.started
        FROM events e JOIN attempts a ON a.event=e.id
        WHERE e.state='failed'
          AND a.number=(SELECT MAX(number) FROM attempts WHERE event=e.id)
        ORDER BY a.started DESC, e.id LIMIT 50
    """)
    return [dict(row) for row in rows]
