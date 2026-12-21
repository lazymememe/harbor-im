#!/usr/bin/env python3
"""Generate checked-in OpenAPI from the executable route registry + explicit contracts."""

import json
import re
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]


def string_schema(**kwargs):
    return dict(type="string", **kwargs)


def integer_schema(**kwargs):
    return dict(type="integer", format="int64", **kwargs)


BOOLEAN_SCHEMA = {"type": "boolean"}


def schema_ref(name):
    return {"$ref": "#/components/schemas/" + name}


def array_schema(items):
    return {"type": "array", "items": items}


def object_schema(properties, required=()):
    return dict(
        type="object",
        properties=properties,
        required=list(required),
        additionalProperties=False,
    )


fields = {
    "username": string_schema(pattern="^[a-z0-9_]{3,32}$"),
    "password": string_schema(
        minLength=12,
        maxLength=72,
        writeOnly=True,
        description="UTF-8 encoded password must also be at most 72 bytes.",
    ),
    "display_name": string_schema(minLength=1, maxLength=80),
    "bio": string_schema(maxLength=500),
    "avatar_id": string_schema(maxLength=32),
    "device_id": string_schema(minLength=1, maxLength=64),
    "device_name": string_schema(minLength=1, maxLength=80),
    "refresh_token": string_schema(minLength=64, maxLength=64, writeOnly=True),
    "session_id": string_schema(maxLength=32),
    "push_token": string_schema(maxLength=256, writeOnly=True),
    "user_id": integer_schema(minimum=1),
    "conversation_id": integer_schema(minimum=1),
    "seq": integer_schema(minimum=1),
    "cursor": string_schema(
        maxLength=1024, description="Opaque conversation-list cursor; restart on 409 list_changed."
    ),
    "before": integer_schema(minimum=0),
    "before_created_at": string_schema(
        format="date-time", description="Last item's created_at. Use with before_sender_id."
    ),
    "before_sender_id": integer_schema(
        minimum=1, description="Last item's sender_id, used to break ties in created_at."
    ),
    "after": integer_schema(minimum=0, default=0),
    "limit": integer_schema(minimum=1, maximum=200, default=50),
    "query": string_schema(minLength=1, maxLength=100),
    "decision": string_schema(enum=["accept", "reject"]),
    "remark": string_schema(maxLength=80),
    "enabled": BOOLEAN_SCHEMA,
    "name": string_schema(minLength=1, maxLength=180),
    "announcement": string_schema(maxLength=2000),
    "role": string_schema(enum=["admin", "member"]),
    "seconds": integer_schema(minimum=0, maximum=2592000),
    "pinned": BOOLEAN_SCHEMA,
    "dnd": BOOLEAN_SCHEMA,
    "hidden": BOOLEAN_SCHEMA,
    "client_msg_id": string_schema(pattern="^[A-Za-z0-9_.:-]{1,64}$"),
    "kind": string_schema(enum=["text", "image", "file", "voice"]),
    "text": string_schema(maxLength=4000),
    "file_id": string_schema(minLength=32, maxLength=32),
    "reply_seq": integer_schema(minimum=0),
    "mentions": dict(array_schema(integer_schema(minimum=1)), maxItems=100),
    "mention_all": BOOLEAN_SCHEMA,
    "mime": string_schema(
        enum=[
            "image/png",
            "image/jpeg",
            "image/gif",
            "image/webp",
            "application/pdf",
            "text/plain",
            "application/octet-stream",
            "audio/mpeg",
            "audio/wave",
            "audio/ogg",
        ]
    ),
    "size": integer_schema(minimum=1, maximum=20971520),
}
# Tuple: required request fields, optional request fields, response schema.
contracts = {
    "auth.register": ("username password display_name device_id device_name", "", "Tokens"),
    "auth.login": ("username password device_id device_name", "", "Tokens"),
    "auth.refresh": ("refresh_token", "", "Tokens"),
    "auth.logout": ("", "", "Revoked"),
    "user.me": ("", "", "Profile"),
    "user.update": ("display_name", "bio avatar_id", "Updated"),
    "user.search": ("query", "after limit", "UserList"),
    "device.list": ("", "session_id limit", "DeviceList"),
    "device.revoke": ("", "", "Revoked"),
    "device.push": ("", "push_token", "Updated"),
    "friend.list": ("", "after limit", "FriendList"),
    "friend.requests": ("", "before_created_at before_sender_id limit", "FriendRequestList"),
    "friend.request": ("user_id", "", "Updated"),
    "friend.respond": ("decision", "", "Updated"),
    "friend.delete": ("", "", "Updated"),
    "friend.remark": ("", "remark", "Updated"),
    "block.list": ("", "after limit", "BlockList"),
    "block.set": ("enabled", "", "Updated"),
    "presence.get": ("", "", "Presence"),
    "conversation.direct": ("user_id", "", "Identifier"),
    "conversation.list": ("", "cursor limit", "ConversationPage"),
    "conversation.get": ("", "", "Conversation"),
    "conversation.settings": ("", "pinned dnd hidden", "Updated"),
    "conversation.clear": ("", "", "Updated"),
    "group.create": ("name", "", "Identifier"),
    "group.update": ("name", "announcement", "Updated"),
    "group.dissolve": ("", "", "Updated"),
    "group.members": ("", "after limit", "MemberList"),
    "group.invite": ("user_id", "", "Updated"),
    "group.apply": ("", "", "Requested"),
    "group.requests": ("", "after limit", "ApplicationList"),
    "group.approve": ("decision", "", "ApprovalResult"),
    "group.leave": ("", "", "Updated"),
    "group.remove": ("", "", "Updated"),
    "group.role": ("role", "", "Updated"),
    "group.member_mute": ("seconds", "", "Updated"),
    "group.mute": ("enabled", "", "Updated"),
    "group.transfer": ("user_id", "", "Updated"),
    "message.send": (
        "client_msg_id kind",
        "text file_id reply_seq mentions mention_all",
        "MessageAck",
    ),
    "message.history": ("", "before limit", "MessageList"),
    "message.search": ("query", "before limit", "MessageList"),
    "message.get": ("", "", "Message"),
    "message.delete": ("", "", "Updated"),
    "message.recall": ("", "", "Updated"),
    "receipt.read": ("seq", "", "Receipt"),
    "receipt.delivered": ("seq", "", "Receipt"),
    "receipt.list": ("", "after limit", "Receipts"),
    "sync.events": ("", "after limit", "SyncPage"),
    "sync.snapshot": ("", "", "Snapshot"),
    "file.initiate": ("name mime size", "", "UploadTicket"),
    "file.metadata": ("", "", "File"),
    "notification.list": ("", "after limit", "NotificationList"),
}
schemas = {
    "Fault": object_schema(
        {"code": string_schema(), "message": string_schema()}, ["code", "message"]
    ),
    "Error": object_schema(
        {"error": schema_ref("Fault"), "request_id": string_schema()}, ["error", "request_id"]
    ),
    "Tokens": object_schema(
        {
            "user_id": integer_schema(),
            "session_id": string_schema(),
            "access_token": string_schema(),
            "refresh_token": string_schema(),
            "expires_at": string_schema(format="date-time"),
        },
        ["user_id", "session_id", "access_token", "refresh_token", "expires_at"],
    ),
    "Updated": object_schema({"updated": BOOLEAN_SCHEMA}, ["updated"]),
    "Revoked": object_schema({"revoked": BOOLEAN_SCHEMA}, ["revoked"]),
    "Requested": object_schema({"requested": BOOLEAN_SCHEMA}, ["requested"]),
    "ApprovalResult": {
        "oneOf": [schema_ref("Updated"), object_schema({"rejected": BOOLEAN_SCHEMA}, ["rejected"])]
    },
    "Identifier": object_schema({"id": integer_schema()}, ["id"]),
    "Profile": object_schema(
        {
            "id": integer_schema(),
            "username": string_schema(),
            "display_name": string_schema(),
            "bio": string_schema(),
            "avatar_id": string_schema(),
            "event_seq": integer_schema(),
        }
    ),
    "User": object_schema(
        {
            "id": integer_schema(),
            "username": string_schema(),
            "display_name": string_schema(),
            "avatar_id": string_schema(),
        }
    ),
    "Device": object_schema(
        {
            "id": string_schema(),
            "device_id": string_schema(),
            "device_name": string_schema(),
            "access_expires": string_schema(format="date-time"),
            "refresh_expires": string_schema(format="date-time"),
            "revoked": integer_schema(enum=[0, 1]),
            "push_disabled": integer_schema(enum=[0, 1]),
            "created_at": string_schema(format="date-time"),
        }
    ),
    "Friend": object_schema(
        {
            "peer_id": integer_schema(),
            "remark": string_schema(),
            "username": string_schema(),
            "display_name": string_schema(),
            "avatar_id": string_schema(),
        }
    ),
    "FriendRequest": object_schema(
        {
            "sender_id": integer_schema(),
            "recipient_id": integer_schema(),
            "status": string_schema(enum=["pending", "accept", "reject"]),
            "created_at": string_schema(format="date-time"),
        },
        ["sender_id", "recipient_id", "status", "created_at"],
    ),
    "Block": object_schema({"peer_id": integer_schema()}),
    "Presence": object_schema(
        {"user_id": integer_schema(), "online": BOOLEAN_SCHEMA, "approximate": BOOLEAN_SCHEMA},
        ["user_id", "online", "approximate"],
    ),
    "Conversation": object_schema(
        {
            "activity_at": string_schema(format="date-time"),
            **{
                k: integer_schema()
                for k in [
                    "id",
                    "owner_id",
                    "seq",
                    "joined_seq",
                    "clear_seq",
                    "read_seq",
                    "delivered_seq",
                    "unread",
                ]
            },
            **{k: string_schema() for k in ["kind", "name", "announcement", "role"]},
            **{k: integer_schema(enum=[0, 1]) for k in ["muted", "pinned", "dnd", "hidden"]},
        }
    ),
    "Member": object_schema(
        {
            "user_id": integer_schema(),
            "display_name": string_schema(),
            "avatar_id": string_schema(),
            "role": string_schema(enum=["owner", "admin", "member"]),
            "joined_seq": integer_schema(),
            "read_seq": integer_schema(),
            "muted_until": {"type": ["string", "null"], "format": "date-time"},
        }
    ),
    "Application": object_schema(
        {
            "conversation_id": integer_schema(),
            "user_id": integer_schema(),
            "status": string_schema(enum=["pending", "accept", "reject"]),
        }
    ),
    "Message": object_schema(
        {
            **{
                k: integer_schema()
                for k in ["id", "conversation_id", "seq", "sender_id", "reply_seq"]
            },
            **{k: string_schema() for k in ["client_msg_id", "kind", "text", "file_id"]},
            "mentions": array_schema(integer_schema()),
            "mention_all": integer_schema(enum=[0, 1]),
            "recalled": integer_schema(enum=[0, 1]),
            "created_at": string_schema(format="date-time"),
        }
    ),
    "MessageAck": object_schema(
        {
            "status": string_schema(enum=["server_received"]),
            "duplicate": BOOLEAN_SCHEMA,
            "conversation_id": integer_schema(),
            "seq": integer_schema(),
            "message_id": integer_schema(),
        },
        ["status", "duplicate", "conversation_id", "seq", "message_id"],
    ),
    "Receipt": object_schema({"read_seq": integer_schema(), "delivered_seq": integer_schema()}),
    "Receipts": object_schema(
        {
            "members": array_schema(
                object_schema(
                    {
                        "user_id": integer_schema(),
                        "read_seq": integer_schema(),
                        "delivered_seq": integer_schema(),
                    }
                )
            ),
            "read_count": integer_schema(),
        }
    ),
    "Event": object_schema(
        {
            "seq": integer_schema(),
            "event_id": integer_schema(),
            "kind": string_schema(),
            "data": {"type": "object", "additionalProperties": True},
            "created_at": string_schema(format="date-time"),
        },
        ["seq", "event_id", "kind", "data", "created_at"],
    ),
    "SyncPage": object_schema(
        {
            "events": array_schema(schema_ref("Event")),
            "next_cursor": integer_schema(),
            "high_watermark": integer_schema(),
            "has_more": BOOLEAN_SCHEMA,
        },
        ["events", "next_cursor", "high_watermark", "has_more"],
    ),
    "File": object_schema(
        {
            "id": string_schema(),
            "owner_id": integer_schema(),
            "name": string_schema(),
            "mime": string_schema(),
            "size": integer_schema(),
            "status": string_schema(enum=["ready"]),
            "created_at": string_schema(format="date-time"),
        }
    ),
    "UploadTicket": object_schema(
        {
            "file_id": string_schema(),
            "upload_path": string_schema(),
            "method": string_schema(enum=["PUT"]),
            "expires_in": integer_schema(),
        }
    ),
    "UploadComplete": object_schema({"file_id": string_schema(), "ready": BOOLEAN_SCHEMA}),
    "Notification": object_schema(
        {
            "job_id": integer_schema(),
            "session_id": string_schema(),
            "conversation_id": integer_schema(),
            "message_seq": integer_schema(),
            "created_at": string_schema(format="date-time"),
        }
    ),
}
for n in [
    "User",
    "Device",
    "Friend",
    "FriendRequest",
    "Block",
    "Conversation",
    "Member",
    "Application",
    "Message",
    "Notification",
]:
    schemas[n + "List"] = array_schema(schema_ref(n))
schemas["ConversationPage"] = object_schema(
    {
        "items": schema_ref("ConversationList"),
        "next_cursor": string_schema(),
        "has_more": BOOLEAN_SCHEMA,
        "revision": integer_schema(),
    },
    ["items", "next_cursor", "has_more", "revision"],
)
schemas["Snapshot"] = object_schema(
    {
        "cursor": integer_schema(),
        "user": schema_ref("Profile"),
        "conversations": schema_ref("ConversationList"),
        "friends": schema_ref("FriendList"),
        "friend_requests": schema_ref("FriendRequestList"),
        "blocks": schema_ref("BlockList"),
        "devices": schema_ref("DeviceList"),
        "group_requests": schema_ref("ApplicationList"),
        "recovery": string_schema(),
    }
)
text = (root / "internal/im/routes.go").read_text()
routes = re.findall(
    r'\{Method:\s*"([A-Z]+)",\s*Path:\s*"([^"]+)",\s*Op:\s*"([^"]+)"(?:,\s*Public:\s*(true|false))?\}',
    text,
)
if not routes:
    raise ValueError("No routes found in internal/im/routes.go")
assert len(routes) == len(contracts), (len(routes), len(contracts))
paths = {}
for method, path, op, public in routes:
    required, optional, response = contracts[op]
    required = required.split()
    optional = optional.split()
    params = [
        {"name": name, "in": "path", "required": True, "schema": fields[name]}
        for name in re.findall(r"\{(\w+)\}", path)
    ]
    item = {
        "operationId": op,
        "summary": op,
        "tags": [op.split(".")[0]],
        "security": [] if public == "true" else [{"bearerAuth": []}],
        "description": "See docs/semantics.md for visibility, permissions, limits, pagination, and retry semantics.",
        "responses": {
            "200": {
                "description": "Committed success. Message ACK is server acceptance, not device delivery or user read.",
                "content": {
                    "application/json": {
                        "schema": object_schema({"data": schema_ref(response)}, ["data"])
                    }
                },
            }
        },
    }
    if method == "GET":
        params += [
            {
                "name": k,
                "in": "query",
                "required": k in required,
                "schema": dict(fields[k], minLength=2, maxLength=32)
                if op == "user.search" and k == "query"
                else fields[k],
            }
            for k in required + optional
        ]
    elif required or optional:
        schema_name = op.replace(".", "_") + "_Request"
        schemas[schema_name] = object_schema(
            {
                k: (
                    dict(fields[k], maxLength=100)
                    if op in ("group.create", "group.update") and k == "name"
                    else fields[k]
                )
                for k in required + optional
            },
            required,
        )
        item["requestBody"] = {
            "required": bool(required),
            "content": {"application/json": {"schema": schema_ref(schema_name)}},
        }
    if params:
        item["parameters"] = params
    for status, description in [
        ("400", "Invalid input"),
        ("401", "Expired/revoked/invalid credentials"),
        ("403", "Permission denied"),
        ("404", "Resource unavailable"),
        ("409", "Conflict; idempotency_conflict when a client ID carries different content"),
        ("410", "Sync cursor expired; recover using snapshot"),
        ("413", "Request too large"),
        ("429", "Rate limited; Retry-After header"),
        ("500", "Internal error"),
        ("503", "Dependency unavailable or transaction contention"),
    ]:
        item["responses"][status] = {
            "description": description,
            "content": {"application/json": {"schema": schema_ref("Error")}},
        }
    paths.setdefault(path, {})[method.lower()] = item
content_path = "/v1/files/{file_id}/content"
paths[content_path] = {}
for method in ["put", "get"]:
    operation = {
        "operationId": "file.upload" if method == "put" else "file.download",
        "tags": ["file"],
        "security": [{"bearerAuth": []}],
        "parameters": [
            {"name": "file_id", "in": "path", "required": True, "schema": fields["file_id"]}
        ],
        "responses": {
            "200": {
                "description": "Upload completed"
                if method == "put"
                else "Private file bytes; Content-Disposition: attachment",
                "content": {
                    "application/json": {
                        "schema": object_schema({"data": schema_ref("UploadComplete")}, ["data"])
                    }
                }
                if method == "put"
                else {
                    "application/octet-stream": {"schema": {"type": "string", "format": "binary"}}
                },
            },
            "default": {
                "description": "Authorization, validation, size, or storage failure",
                "content": {"application/json": {"schema": schema_ref("Error")}},
            },
        },
    }
    if method == "put":
        operation["requestBody"] = {
            "required": True,
            "content": {
                "application/octet-stream": {"schema": {"type": "string", "format": "binary"}}
            },
        }
        operation["description"] = (
            "Send raw bytes, not multipart. Must match declared size/MIME; maximum 20 MiB. Pending upload expires in 24 hours."
        )
    paths[content_path][method] = operation
for path, op in [
    ("/healthz", "health"),
    ("/readyz", "readiness"),
    ("/metrics", "metrics"),
    ("/openapi.json", "openapi"),
]:
    paths[path] = {
        "get": {
            "operationId": op,
            "security": [],
            "responses": {
                "200": {
                    "description": "Process health / dependency readiness / Prometheus metrics / this OpenAPI document"
                },
                "503": {"description": "Dependency not ready"},
            },
        }
    }
paths["/v1/ws"] = {
    "get": {
        "operationId": "websocket",
        "security": [],
        "description": "HTTP Upgrade to WebSocket, then authenticate in the first frame within 5 seconds. See docs/websocket.md. Tokens are never accepted in URLs.",
        "responses": {
            "101": {"description": "WebSocket protocol upgrade"},
            "403": {"description": "Origin rejected"},
            "429": {"description": "Handshake rate limited"},
        },
    }
}
schemas["ReplyCandidate"] = object_schema(
    {
        "id": integer_schema(minimum=1, maximum=3),
        "label": string_schema(),
        "text": string_schema(minLength=1, maxLength=4000),
    },
    ["id", "label", "text"],
)
schemas["ReplySuggestions"] = object_schema(
    {
        "mode": string_schema(enum=["reply", "polish"]),
        "conversation_id": integer_schema(),
        "context_last_seq": integer_schema(minimum=0),
        "candidates": dict(array_schema(schema_ref("ReplyCandidate")), minItems=3, maxItems=3),
    },
    ["mode", "conversation_id", "context_last_seq", "candidates"],
)
paths["/v1/conversations/{conversation_id}/suggestions"] = {
    "post": {
        "operationId": "assistant.suggest",
        "tags": ["assistant"],
        "security": [{"bearerAuth": []}],
        "summary": "Generate three reply or rewrite drafts",
        "description": "HTTP only. Empty/whitespace draft selects reply mode; otherwise polish. The optional Python assistant reads the latest 30 visible messages using the current session. Does not send messages or mark them read. Limit 10 calls per user/minute; maximum 45 seconds. See docs/assistant.md.",
        "parameters": [
            {
                "name": "conversation_id",
                "in": "path",
                "required": True,
                "schema": fields["conversation_id"],
            }
        ],
        "requestBody": {
            "required": True,
            "content": {
                "application/json": {
                    "schema": object_schema({"draft": string_schema(maxLength=4000, default="")})
                }
            },
        },
        "responses": {
            "200": {
                "description": "Three private suggestions; select one into the composer and send with message.send after user confirmation.",
                "content": {
                    "application/json": {
                        "schema": object_schema({"data": schema_ref("ReplySuggestions")}, ["data"])
                    }
                },
            },
            "default": {
                "description": "400 invalid input; 401/403/404 unauthorized history; 409 empty_context/context_changed; 429 rate limit; 502 model/response error; 503 service/model not configured or unavailable; 504 timeout.",
                "content": {"application/json": {"schema": schema_ref("Error")}},
            },
        },
    }
}
paths["/assistant"] = {
    "get": {
        "operationId": "assistant.demo",
        "security": [],
        "description": "Browser conversation demo with a reply/rewrite button. Sign in using an existing Harbor account.",
        "responses": {"200": {"description": "HTML page"}},
    }
}
spec = {
    "openapi": "3.1.0",
    "info": {
        "title": "Harbor IM API",
        "version": "1.1.0",
        "description": "Standalone Go/MySQL IM backend. All authenticated resource operations revalidate current session and membership. Integer IDs/cursors are signed 64-bit; clients must preserve integer precision. REST success envelope: {data: ...}. SQL boolean fields are 0/1; protocol booleans are true/false.",
    },
    "servers": [{"url": "http://localhost:18080"}],
    "paths": paths,
    "components": {
        "securitySchemes": {
            "bearerAuth": {
                "type": "http",
                "scheme": "bearer",
                "bearerFormat": "opaque 256-bit random token",
            }
        },
        "schemas": schemas,
    },
}
output = Path(sys.argv[1]) if len(sys.argv) > 1 else root / "api/openapi.json"
output.write_text(json.dumps(spec, ensure_ascii=False, indent=2) + "\n")
print(
    f"Generated {len(paths)} paths, {sum(len(v) for v in paths.values())} operations, {len(schemas)} schemas"
)
