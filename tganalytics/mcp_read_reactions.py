"""Read the authenticated account's reaction to one message, without its text."""

from typing import Annotated

from mcp.server.fastmcp.exceptions import ToolError
from pydantic import Field
from telethon.tl.types import PeerUser, ReactionCustomEmoji, ReactionEmoji


def extract_own_reactions(reactions):
    """Return selected TL reactions, or None when Telegram omits account state."""
    if reactions is None:
        return []
    if getattr(reactions, "min", False):
        return None
    return [item.reaction for item in reactions.results if item.chosen_order is not None]


def own_reaction_date(reactions, account_id: int, reaction):
    """Look up the selected account's timestamp by peer identity, regardless of `my`."""
    return max((
        item.date for item in getattr(reactions, "recent_reactions", None) or []
        if item.peer_id == PeerUser(account_id) and item.reaction == reaction and item.date
    ), default=None)


def register_reaction_reads(mcp, ctx, safe_call):
    @mcp.tool(annotations={"readOnlyHint": True, "destructiveHint": False})
    async def tg_get_message_reactions(
        group: str, message_id: Annotated[int, Field(strict=True, gt=0)],
    ) -> dict:
        """Read own reaction metadata; absence does not disprove a historical effect."""
        if not group.strip() or type(message_id) is not int or message_id <= 0:
            raise ToolError("invalid_reaction_target")
        manager = await ctx.get_manager()
        entity = await manager._resolve_read_entity(group, allow_users=True)
        if entity is None:
            raise ToolError("reaction_target_unavailable")
        message = await safe_call(
            ctx.client.get_messages, entity, ids=message_id, operation_type="api",
        )
        if not message or getattr(message, "id", None) != message_id:
            raise ToolError("reaction_message_unavailable")
        own, custom = [], []
        selected = extract_own_reactions(getattr(message, "reactions", None))
        if selected is None:
            raise ToolError("reaction_state_minimized")
        for reaction in selected:
            if isinstance(reaction, ReactionEmoji):
                own.append(reaction.emoticon)
            elif isinstance(reaction, ReactionCustomEmoji):
                custom.append(reaction.document_id)
            else:
                raise ToolError("reaction_type_unavailable")
        return {"message_id": message_id, "own_reactions": own,
                "own_custom_emoji_ids": custom, "observed": True}
