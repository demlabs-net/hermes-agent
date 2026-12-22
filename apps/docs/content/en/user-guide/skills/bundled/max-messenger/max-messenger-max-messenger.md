---
title: "Max Messenger — MAX messenger integration for sales outreach"
sidebar_label: "Max Messenger"
description: "MAX messenger integration for sales outreach"
---

<!-- This page is auto-generated from the skill's SKILL.md by apps/docs/scripts/generate-skill-docs.py. Edit the source SKILL.md, not this page. -->

# Max Messenger

MAX messenger integration for sales outreach.

## Skill metadata

| | |
|---|---|
| Source | Bundled (installed by default) |
| Path | `skills/max-messenger` |
| Version | `1.0.0` |
| Author | DemLabs |
| License | MIT |
| Platforms | linux |
| Tags | `max`, `messenger`, `russian`, `bot`, `sales` |

## Reference: full SKILL.md

:::info
The following is the complete skill definition that Hermes loads when this skill is triggered. This is what the agent sees as instructions when the skill is active.
:::

# MAX Messenger Skill

## When to Use
Use this skill to send messages via MAX (Макс) messenger bot API.

## MAX Bot API
- Documentation: https://dev.max.ru/docs
- JavaScript SDK: https://dev.max.ru/docs/chatbots/bots-coding/js
- Golang SDK: https://dev.max.ru/docs/chatbots/bots-coding/go

## Setup Requirements
1. Register on https://business.max.ru
2. Create organization profile
3. Create bot via platform
4. Get bot token
5. Set MAX_BOT_TOKEN in .env

## API Endpoints
- Base URL: https://bot-api.max.ru
- Send message: POST /messages
- Get updates: GET /updates

## Message Types
- Text messages
- Rich text (HTML)
- Buttons (inline keyboard)
- Media (images, files)

## Sales Templates
Use personalized templates for cold outreach.
