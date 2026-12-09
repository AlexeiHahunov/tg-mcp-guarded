"""One-shot operator RPCs scoped to the named Telegram Business bot."""

from telethon import functions as rpc, types as tl

from tganalytics.infra.voice_ipc import VoiceRejected, positive_id
from tganalytics.infra.voice_telegram import voice_safe_call


async def connected_bot(client, bot_id):
    result = await voice_safe_call(
        client, rpc.account.GetConnectedBotsRequest(), flood_sleep_threshold=0
    )
    if not isinstance(result, tl.account.ConnectedBots):
        raise RuntimeError("business_status_unavailable")
    matches = [bot for bot in result.connected_bots if bot.bot_id == bot_id]
    if len(matches) > 1:
        raise VoiceRejected("ambiguous_business_bot")
    return result, matches[0] if matches else None


async def business_operation(client, bot_id, *, disconnect=False):
    if not positive_id(bot_id):
        raise VoiceRejected("invalid_business_bot")
    result, connected = await connected_bot(client, bot_id)
    if not disconnect or connected is None:
        return {
            "success": True,
            "recall_business_connected": connected is not None,
            "disconnected": False,
        }

    inputs = {
        user.id: tl.InputUser(user.id, user.access_hash)
        for user in result.users
        if isinstance(user, tl.User) and user.access_hash is not None
    }
    if bot_id not in inputs or not any(
        isinstance(user, tl.User) and user.id == bot_id and user.bot for user in result.users
    ):
        raise VoiceRejected("business_bot_identity_unavailable")
    recipients = connected.recipients
    try:
        scopes = tl.InputBusinessBotRecipients(
            existing_chats=recipients.existing_chats,
            new_chats=recipients.new_chats,
            contacts=recipients.contacts,
            non_contacts=recipients.non_contacts,
            exclude_selected=recipients.exclude_selected,
            users=(
                [inputs[user] for user in recipients.users]
                if recipients.users is not None
                else None
            ),
            exclude_users=(
                [inputs[user] for user in recipients.exclude_users]
                if recipients.exclude_users is not None
                else None
            ),
        )
    except KeyError:
        raise VoiceRejected("business_recipients_unavailable") from None
    request = rpc.account.UpdateConnectedBotRequest(
        bot=inputs[bot_id],
        recipients=scopes,
        deleted=True,
    )
    try:
        await voice_safe_call(client, request, flood_sleep_threshold=0)
    except Exception as exc:
        # A transport exception can arrive after Telegram applied the update.
        # Read back first and preserve the original error if still connected.
        try:
            _, after = await connected_bot(client, bot_id)
        except Exception:
            raise exc from None
        if after is not None:
            raise
    else:
        _, after = await connected_bot(client, bot_id)
        if after is not None:
            raise VoiceRejected("business_disconnect_unconfirmed")
    return {"success": True, "recall_business_connected": False, "disconnected": True}
