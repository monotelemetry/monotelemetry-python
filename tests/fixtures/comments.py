from monotelemetry import event, scope


def post(comment_id: str):
    with scope(comment_id=comment_id):
        event("comment.posted")
