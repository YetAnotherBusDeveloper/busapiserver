"""Account features shared by the app, the Discord bot and MCP (AI) clients.

Layout
------
``common``      Errors (``{"detail", "code"}`` bodies, same shape as guest mode).
``scopes``      Scope names shared by Discord links and MCP grants.
``actors``      Who is calling: a device token, a service client acting for a
                linked external user, or an MCP client acting through an OAuth
                grant. Account functions accept any of them and check scopes.
``links``       One-time link codes and the account-approved links behind them.
``mcp_access``  MCP grants as the service layer sees them: checks at write,
                push and fetch time, and release on revocation.
``events``      Outbox a service client long-polls (at-least-once, leased).
``push``        FCM to one account's own registered devices.
``devices``     Push registration and remote-request targets.
``trips``       Remote trip-tracking requests and their status machine.
``reminders``   Explicit arrival reminders and their evaluation.
``shares``      Server-validated routes pushed to one of the account's devices.
``engine``      The primary-only background dispatcher.

REST endpoints live under ``/api/v1/account/**`` or ``/api/v1/integrations/**``;
MCP tools under ``/mcp`` (``app.mcp_account_tools``). All are PRIMARY in
``app.cluster.routing``. There is one implementation of each feature: MCP and
the bot call these functions, never each other.
"""
