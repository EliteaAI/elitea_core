"""#8051: when an MCP call may delete a toolkit. Pure, so it is testable without a database."""
from typing import Optional


def delete_refusal(shared: bool, linked_versions: int, attachment_versions: int,
                   index_schedules: int = 0, live_mandates: int = 0) -> Optional[str]:
    """Why a toolkit may not be deleted through MCP, or None when it is unshared and unreferenced.

    Index schedules would be deleted with it (``ondelete=CASCADE``), and a live mandate would be left pointing at
    nothing, so both count as references."""
    if shared:
        return "The toolkit is shared, so it was not deleted. Unshare it in the UI first."
    if linked_versions:
        return (f"The toolkit is still linked to {linked_versions} agent or pipeline version(s), "
                "so it was not deleted. Unlink it first.")
    if attachment_versions:
        return f"The toolkit is the attachment toolkit of {attachment_versions} version(s), so it was not deleted."
    if index_schedules:
        return (f"The toolkit has {index_schedules} index schedule(s) that would be deleted with it, "
                "so it was not deleted. Remove the schedules first.")
    if live_mandates:
        return (f"The toolkit is covered by {live_mandates} live autonomous mandate(s), "
                "so it was not deleted. Revoke them first.")
    return None
