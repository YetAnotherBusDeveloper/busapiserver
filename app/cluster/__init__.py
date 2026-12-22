"""Multi-server (primary/replica) deployment support.

Overview of the modules:

``config``        ``ClusterConfig`` -- role, node id and primary endpoint from env.
``routing``       The single registry deciding which requests a replica forwards to
                  the primary (app-data authority) and which it serves itself.
``internal``      Header names, internal-token checks and stable error bodies.
``primary``       Replica-side primary monitor, HTTP client and token introspection.
``middleware``    ``ClusterMiddleware`` -- forwarding, loop prevention, guest mode.
``snapshots``     Primary-side consistent static-database snapshots + manifest.
``replica_sync``  Replica-side snapshot download, verification and activation.
``analytics``     Replica analytics spool shipped to the primary.
``runtime``       ``ClusterRuntime`` glue: readiness, service status, workers.

A deployment without any of the new environment variables runs as a single
primary and behaves exactly as before.
"""
