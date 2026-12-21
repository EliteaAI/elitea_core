"""#8051: when an MCP call may delete a toolkit. Pure, so it is testable without a database."""
from typing import Optional


def delete_refusal(shared: bool, linked_versions: int, attachment_versions: int) -> Optional[str]:
    """Why a toolkit may not be deleted through MCP, or None when it is unshared and unreferenced."""
    if shared:
        return "The toolkit is shared, so it was not deleted. Unshare it in the UI first."
    if linked_versions:
        return (f"The toolkit is still linked to {linked_versions} agent or pipeline version(s), "
                "so it was not deleted. Unlink it first.")
    if attachment_versions:
        return f"The toolkit is the attachment toolkit of {attachment_versions} version(s), so it was not deleted."
    return None
