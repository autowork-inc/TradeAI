# TradeAI

A live market analyst for Binance USDT perpetuals, built by Volodymyr Karpenko.

This is the public face of the project. The source code, strategy and trading logic are private; I am happy to show the system and talk about its engineering in an interview.

> Research project. It runs in shadow mode only: virtual trades on the live market, no real money. Nothing here is investment advice.

## What it does

- collects and analyses live market data
- replays historical data and keeps trade statistics
- shows everything in a login-protected, read-only web dashboard
- exposes the platform to AI tools through an MCP server

## Engineering

- **Python** services that run unattended on a Linux server
- **SQLite** storage, WebSocket and REST market data
- watchdog and heartbeat checks so a silent stop is visible
- automated tests

## More

Other projects: [portfolio](https://github.com/autowork-inc/portfolio)

© Volodymyr Karpenko. All rights reserved.
