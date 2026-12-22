"""First-party integrations: the Discord bot and the account features it drives.

Layout
------
``common``     Errors (``{"detail", "code"}`` bodies, same shape as guest mode).
``actors``     Who is calling: a device token, or a service client acting for a
               linked external user. Platform-independent account APIs accept
               either and check scopes.
``links``      One-time link codes and the account-approved links behind them.
``events``     Outbox a service client long-polls (at-least-once, leased).
``push``       FCM to one account's own registered devices.
``devices``    Push registration and remote-request targets.
``trips``      Remote trip-tracking requests and their status machine.
``reminders``  Explicit arrival reminders and their evaluation.
``engine``     The primary-only background dispatcher.

Every endpoint lives under ``/api/v1/account/**`` or ``/api/v1/integrations/**``,
both PRIMARY in ``app.cluster.routing``.
"""
