import os

from django.db import migrations

AUTH_USER_TRIGGERS = [
    "entity_contributor_aut",
    "entity_owner_aut",
    "collection_contributor_aut",
    "collection_owner_aut",
    "data_contributor_aut",
    "data_owner_aut",
]


def load_triggers(apps, schema_editor):
    file_path = os.path.join(os.path.dirname(__file__), "triggers_auth_user.sql")
    with open(file_path) as fh, schema_editor.connection.cursor() as c:
        c.execute(fh.read())


def remove_trigger_condition(apps, schema_editor):
    with schema_editor.connection.cursor() as c:
        for name in AUTH_USER_TRIGGERS:
            c.execute(
                f"CREATE OR REPLACE TRIGGER {name} AFTER UPDATE ON auth_user "
                f"FOR EACH ROW EXECUTE PROCEDURE {name}();"
            )


class Migration(migrations.Migration):
    """Rebuild search vectors only when a user's username or name changes.

    Only the auth_user triggers are recreated, which locks auth_user against
    writers until the migration commits. The migration is atomic, so a lock
    timeout rolls everything back and the migration can be run again.
    """

    dependencies = [("flow", "0039_queue_annotated_entity_search")]

    operations = [
        # Fail instead of queueing writers to auth_user, such as logins. The
        # second operation sets the timeout when reversing, since the operations
        # then run in reverse order.
        migrations.RunSQL(
            "SET LOCAL lock_timeout = '5s';", reverse_sql=migrations.RunSQL.noop
        ),
        migrations.RunPython(load_triggers, reverse_code=remove_trigger_condition),
        migrations.RunSQL(
            migrations.RunSQL.noop, reverse_sql="SET LOCAL lock_timeout = '5s';"
        ),
    ]
