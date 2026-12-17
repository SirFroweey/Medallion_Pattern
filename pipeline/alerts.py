"""Tell people when a lakehouse task fails for good, through the tenant's SNS topic."""

from pipeline.aws_backend import aws_client

SUBJECT_LIMIT = 100


def failure_alert(context):
    """Build the message. It names the error type only, because error text can contain source data."""
    task = context["ti"]
    lines = [
        f"DAG: {task.dag_id}",
        f"Task: {task.task_id}",
        f"Run: {context['run_id']}",
        f"Attempts: {task.try_number}",
        f"Error: {type(context.get('exception')).__name__}",
        f"Log: {task.log_url}",
    ]
    return f"Airflow task failed: {task.dag_id}"[:SUBJECT_LIMIT], "\n".join(lines)


def notify_failure(topic_arn):
    """Return an Airflow callback. Airflow calls it once a task has used up its retries."""

    def callback(context):
        subject, message = failure_alert(context)
        with aws_client("sns") as client:
            client.publish(TopicArn=topic_arn, Subject=subject, Message=message)

    return callback
