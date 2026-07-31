"""Control-plane API package.

`create_app` is the composition point; everything else is a router or a store
it depends on. Nothing here executes a pipeline.
"""

from control_plane.app import API_PREFIX, API_VERSION, Settings, create_app

__all__ = ["API_PREFIX", "API_VERSION", "Settings", "create_app"]
