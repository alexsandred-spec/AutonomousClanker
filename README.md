# 🤖 Autonomous Clanker Token Bot

An automated cryptocurrency trading bot that monitors and purchases newly created tokens on the Base blockchain, specifically focusing on tokens created through the Clanker platform on Farcaster.

## 🎯 Features

- **Real-time Blockchain Monitoring**: Monitors Uniswap V3 and V4 factory contracts for new token creation events
- **Farcaster Social Integration**: Tracks Farcaster users, follower counts, and wallet addresses
- **Intelligent Autobuy System**: Automatically purchases tokens based on creator's social metrics
- **Multi-Protocol Support**: Compatible with both Uniswap V3 and V4 trading protocols
- **Tiered Strategy**: Adjusts buy amounts and gas prices based on creator follower count
- **Test Mode**: Safe testing environment with minimal ETH amounts

## 📊 Trading Tiers

The bot implements a follower-based tiered buying strategy:

| Tier | Followers | Buy Amount | Gas Price | Description |
|------|-----------|------------|-----------|-------------|
| **Minimum** | 5-49 | 0.5 ETH | 5 gwei | Entry tier |
| **High** | 500+ | 0.5 ETH | 5 gwei | Established creators |
| **Mega** | 10,000+ | 0.5 ETH | 5 gwei | Influencers |
| **Ultra** | 50,000+ | 0.5 ETH | 5 gwei | Top creators |

## 🛠️ Installation

### Prerequisites

- Python 3.8+
- pip package manager
- Base blockchain RPC endpoint (e.g., from Chainstack, Alchemy, or Infura)
- Ethereum wallet with Base ETH for trading

### Setup Steps

1. **Clone the repository**
```bash
git clone https://github.com/yourusername/AutonomousClanker.git
cd AutonomousClanker
```

2. **Install dependencies**
```bash
pip install -r requirements.txt
```

3. **Configure the bot**

Copy the example configuration files:
```bash
cp config.example.json config.json
cp pk.example.json pk.json
```

Edit `config.json`:
- Add your Base RPC URL (replace `YOUR_API_KEY`)
- Adjust autobuy settings as needed
- Configure follower thresholds and buy amounts

Edit `pk.json`:
- Add your wallet's private key (without `0x` prefix)

4. **Create necessary directories**
```bash
mkdir -p dbs logs
```

## 🚀 Usage

### Start the Bot

```bash
python tokenMonitor.py
```

### Test Mode

To test without risking large amounts:
1. Edit `config.json`
2. Set `test_mode.enabled` to `true`
3. Adjust `test_mode.buy_amount_eth` to a small value (e.g., 0.0001)

### Monitoring Mode Only

To monitor without autobuying:
1. Set `autobuy.enabled` to `false` in `config.json`
2. Set `monitoring_mode.enabled` to `true`

## 📁 Project Structure

```
AutonomousClanker/
├── tokenMonitor.py          # Main bot script
├── config.json              # Configuration (not in git)
├── pk.json                  # Private key (not in git)
├── aggregators/             # Trading protocol implementations
│   ├── uniswapv3.py        # Uniswap V3 swap logic
│   └── uniswapv4.py        # Uniswap V4 swap logic
├── dbs/                     # Database files (not in git)
│   ├── tracked.json        # Tracked users
│   ├── autobuy_history.json # Transaction history
│   └── ...
└── logs/                    # Log files (not in git)
    ├── farcaster_monitor.log
    └── autobuy.log
```

## ⚙️ Configuration

### Key Settings in `config.json`

```json
{
  "blockchain": {
    "rpc_url": "your_rpc_endpoint",
    "poll_interval": 0.0025
  },
  "autobuy": {
    "enabled": true,
    "min_followers": 5,
    "default_buy_amount_eth": 0.5,
    "slippage": 100
  }
}
```

### Autobuy Parameters

- `min_followers`: Minimum follower count to trigger autobuy
- `default_buy_amount_eth`: Base ETH amount to spend
- `slippage`: Slippage tolerance in basis points (100 = 1%)
- Gas prices are automatically calculated based on follower tiers

## 🔒 Security

### ⚠️ CRITICAL SECURITY WARNINGS

1. **NEVER commit `pk.json` to GitHub** - It contains your private key!
2. **NEVER commit `config.json` with real API keys**
3. **Keep `dbs/` and `logs/` directories private** - They contain your trading history
4. **Use a dedicated wallet** - Don't use your main wallet for this bot
5. **Start with test mode** - Always test with small amounts first

### Best Practices

- Use a fresh wallet with only the funds you're willing to risk
- Keep your private key secure and never share it
- Monitor gas prices on the Base network to avoid overpaying
- Regularly review transaction logs
- Test configuration changes in test mode first

## 📊 Monitoring & Logs

The bot creates detailed logs in the `logs/` directory:

- **farcaster_monitor.log**: General monitoring activity
- **autobuy.log**: All purchase transactions and decisions

Transaction history is stored in `dbs/autobuy_history.json` with details like:
- Token address and symbol
- Creator username and follower count
- Amount purchased and tokens received
- Transaction hash
- Gas used

## 🐛 Troubleshooting

### Common Issues

**Bot not buying tokens**
- Check if autobuy is enabled in config
- Verify private key is loaded correctly
- Ensure wallet has sufficient ETH balance
- Check minimum follower threshold

**RPC Connection Errors**
- Verify RPC URL and API key are correct
- Check if RPC provider is experiencing issues
- Try a different RPC endpoint

**Transaction Failures**
- Increase gas price settings
- Check slippage tolerance
- Verify token liquidity exists

## 📝 Requirements

```txt
web3>=6.0.0
requests>=2.31.0
aiohttp>=3.9.0
aiofiles>=23.0.0
eth-account>=0.10.0
aiolimiter>=1.1.0
```

## ⚖️ Legal & Disclaimer

**USE AT YOUR OWN RISK**

This software is provided "as is" without warranty of any kind. Cryptocurrency trading involves substantial risk of loss. The authors are not responsible for any financial losses incurred through the use of this bot.

- This bot makes real financial transactions
- You could lose all funds in the wallet
- Test thoroughly before using with significant amounts
- Understand the risks of automated trading
- Comply with all applicable laws and regulations

## 🤝 Contributing

Contributions are welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/improvement`)
3. Commit your changes (`git commit -am 'Add new feature'`)
4. Push to the branch (`git push origin feature/improvement`)
5. Create a Pull Request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🙏 Acknowledgments

- Clanker team for the token creation platform
- Farcaster for the decentralized social protocol
- Uniswap for the DEX infrastructure
- Base blockchain for the L2 infrastructure

## 📞 Support

For issues and questions:
- Open an issue on GitHub
- Check existing issues for solutions
- Review logs for error details

---

**Remember: Never share your private keys, always test with small amounts first, and understand the risks involved in automated cryptocurrency trading.**
