import json
import time
import os
import re
import sys
import logging
import threading
import asyncio
from datetime import datetime, timedelta
from web3 import Web3, exceptions
from web3.providers import HTTPProvider
import requests
from typing import Dict, List, Optional, Set, Tuple
import locale
import codecs
import aiohttp
import aiofiles
import importlib.util
from concurrent.futures import ThreadPoolExecutor
from asyncio import Lock as AsyncLock
from aiolimiter import AsyncLimiter


# Fix Windows console encoding for emojis
if sys.platform == "win32":
    # Set console code page to UTF-8
    os.system("chcp 65001 > nul")
    # Ensure stdout/stderr use UTF-8
    sys.stdout.reconfigure(encoding="utf-8")
    sys.stderr.reconfigure(encoding="utf-8")

# Global cache for loaded aggregators
aggregator_cache = {}

farcaster_rate_limiter = AsyncLimiter(10, 1)

# Test mode flag
test_mode_active = False
test_buy_completed = False
test_buy_lock = threading.Lock()

# Buy RPC monitoring
buy_rpc_status = {"is_healthy": True, "last_check": None, "error_count": 0}
buy_rpc_lock = threading.Lock()

# Thread pool for blocking operations
executor = ThreadPoolExecutor(max_workers=10)

# Async locks for file operations
blockchain_state_lock = AsyncLock()


# Add this function after the imports section (around line 100)
async def fetch_v4_pool_data(
    token_address: str, session: aiohttp.ClientSession = None
) -> Optional[dict]:
    """Fetch V4 pool data from the pool API"""
    api_url = f"http://216.128.183.144:9999/{token_address}"

    try:
        # Create a session if not provided
        if session is None:
            timeout = aiohttp.ClientTimeout(total=5)
            async with aiohttp.ClientSession(timeout=timeout) as temp_session:
                async with temp_session.get(api_url) as response:
                    if response.status == 200:
                        data = await response.json()
                        return data
        else:
            async with session.get(api_url) as response:
                if response.status == 200:
                    data = await response.json()
                    return data

        blockchain_logger.warning(
            f"Failed to fetch V4 pool data for {token_address}: HTTP {response.status}"
        )
        return None

    except asyncio.TimeoutError:
        blockchain_logger.warning(f"Timeout fetching V4 pool data for {token_address}")
        return None
    except Exception as e:
        blockchain_logger.error(f"Error fetching V4 pool data for {token_address}: {e}")
        return None


def load_aggregator(pool_type):
    """Dynamically load the appropriate aggregator module"""
    if pool_type in aggregator_cache:
        return aggregator_cache[pool_type]

    try:
        # Construct path to aggregator
        module_path = os.path.join("aggregators", f"{pool_type}.py")

        # Check if file exists
        if not os.path.exists(module_path):
            main_logger.error(f"Aggregator file not found: {module_path}")
            return None

        # Load the module
        spec = importlib.util.spec_from_file_location(pool_type, module_path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        # Cache the module
        aggregator_cache[pool_type] = module
        main_logger.info(f"Loaded aggregator: {pool_type}")
        return module
    except Exception as e:
        main_logger.error(f"Error loading aggregator {pool_type}: {e}")
        return None


# ==============================================================================
# --- CONFIGURATION LOADING ---
# ==============================================================================


def load_config():
    """Load configuration from config.json"""
    try:
        with open("config.json", "r", encoding="utf-8") as f:
            config = json.load(f)

        # Convert old format to new format if needed
        if "factory_contract_address" in config.get("blockchain", {}):
            # Old format detected, convert to new format
            old_blockchain = config["blockchain"]
            config["blockchain"]["factories"] = {
                "v3": {
                    "address": old_blockchain.get("factory_contract_address"),
                    "event_signature": old_blockchain.get(
                        "token_created_event_signature"
                    ),
                }
            }
            # Remove old keys
            config["blockchain"].pop("factory_contract_address", None)
            config["blockchain"].pop("token_created_event_signature", None)

        return config
    except FileNotFoundError:
        print("❌ config.json not found. Please create it from config.example.json")
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"❌ Invalid JSON in config.json: {e}")
        sys.exit(1)


def load_private_key():
    """Load private key from pk.json"""
    try:
        with open("pk.json", "r", encoding="utf-8") as f:
            data = json.load(f)
            return data.get("private_key")
    except FileNotFoundError:
        print("❌ pk.json not found. Please create it with your private key")
        return None
    except json.JSONDecodeError as e:
        print(f"❌ Invalid JSON in pk.json: {e}")
        return None


# Load configuration
CONFIG = load_config()
PRIVATE_KEY = load_private_key()

# Set test mode from config
test_mode_active = CONFIG.get("test_mode", {}).get("enabled", False)

# Set monitoring mode from config
monitoring_mode_active = CONFIG.get("monitoring_mode", {}).get("enabled", False)

# Create necessary directories
for dir_path in ["dbs", "logs"]:
    os.makedirs(dir_path, exist_ok=True)

# ==============================================================================
# --- FILE PATHS ---
# ==============================================================================

OUTPUT_FILENAME = os.path.join("dbs", "tracked.json")
LAST_CHECKED_FILENAME = os.path.join("dbs", "last_checked.json")
ABI_FILENAME = os.path.join("dbs", "abi.json")
SEEN_FIDS_FILENAME = os.path.join("dbs", "seen_fids.json")  # Renamed from fid.json
SEEN_WALLETS_FILENAME = os.path.join("dbs", "seen_wallets.json")  # New file
LOG_FILE = os.path.join("logs", "farcaster_monitor.log")
AUTOBUY_LOG_FILE = os.path.join("logs", "autobuy.log")
BLOCKCHAIN_STATE_FILE = os.path.join("dbs", "blockchain_state.json")

# ==============================================================================
# --- LOGGING CONFIGURATION WITH UTF-8 ENCODING ---
# ==============================================================================


# Create custom formatter that handles Unicode
class Utf8Formatter(logging.Formatter):
    def format(self, record):
        try:
            return super().format(record)
        except Exception:
            # Fallback for any encoding issues
            record.msg = record.msg.encode("utf-8", "replace").decode("utf-8")
            return super().format(record)


# Create UTF-8 stream handler for console
class Utf8StreamHandler(logging.StreamHandler):
    def __init__(self):
        super().__init__(sys.stdout)

    def emit(self, record):
        try:
            msg = self.format(record)
            stream = self.stream
            stream.write(msg + self.terminator)
            self.flush()
        except Exception:
            self.handleError(record)


# Configure logging with UTF-8 support
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        Utf8StreamHandler(),
    ],
)

# Create separate loggers for different components
farcaster_logger = logging.getLogger("farcaster")
blockchain_logger = logging.getLogger("blockchain")
main_logger = logging.getLogger("main")
rpc_monitor_logger = logging.getLogger("rpc_monitor")

# Create autobuy logger with separate file
autobuy_logger = logging.getLogger("autobuy")
autobuy_handler = logging.FileHandler(AUTOBUY_LOG_FILE, encoding="utf-8")
autobuy_handler.setFormatter(
    Utf8Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s")
)
autobuy_logger.addHandler(autobuy_handler)

uniswapv3_aggregator = load_aggregator("uniswapv3")
uniswapv4_aggregator = load_aggregator("uniswapv4")

if not uniswapv3_aggregator:
    print(
        "❌ Failed to load UniswapV3 aggregator. Please ensure aggregators/uniswapv3.py exists"
    )
    sys.exit(1)

if not uniswapv4_aggregator:
    print(
        "❌ Failed to load UniswapV4 aggregator. Please ensure aggregators/uniswapv4.py exists"
    )
    sys.exit(1)

# ==============================================================================
# --- SHARED DATA & THREADING LOCK ---
# ==============================================================================

tracked_users_data: Dict[str, dict] = (
    {}
)  # username -> {fid, followerCount, wallets, lastWalletUpdate}
seen_fids: Dict[str, int] = {}  # fid -> token count
seen_wallets: Dict[str, int] = {}  # wallet -> token count
data_lock = threading.Lock()
seen_lock = threading.Lock()  # For both seen_fids and seen_wallets
is_farcaster_synced = False

# ==============================================================================
# --- STYLING & LOGGING ---
# ==============================================================================

if sys.platform == "win32":
    os.system("color")


class LogStyle:
    GREEN, YELLOW, RED, BLUE, CYAN, BOLD, HEADER, ENDC = (
        "\033[92m",
        "\033[93m",
        "\033[91m",
        "\033[94m",
        "\033[96m",
        "\033[1m",
        "\033[95m",
        "\033[0m",
    )


# ==============================================================================
# --- ABI LOADING ---
# ==============================================================================


def load_abis():
    """Load ABIs from abi.json file"""
    try:
        with open(ABI_FILENAME, "r", encoding="utf-8") as f:
            abis = json.load(f)

        # Add V4 ABI if not present
        if "v4_token_created_abi" not in abis:
            abis["v4_token_created_abi"] = [
                {
                    "anonymous": False,
                    "inputs": [
                        {"indexed": False, "name": "msgSender", "type": "address"},
                        {"indexed": True, "name": "tokenAddress", "type": "address"},
                        {"indexed": True, "name": "tokenAdmin", "type": "address"},
                        {"indexed": False, "name": "tokenImage", "type": "string"},
                        {"indexed": False, "name": "tokenName", "type": "string"},
                        {"indexed": False, "name": "tokenSymbol", "type": "string"},
                        {"indexed": False, "name": "tokenMetadata", "type": "string"},
                        {"indexed": False, "name": "tokenContext", "type": "string"},
                        {"indexed": False, "name": "startingTick", "type": "int24"},
                        {"indexed": False, "name": "poolHook", "type": "address"},
                        {"indexed": False, "name": "poolId", "type": "bytes32"},
                        {"indexed": False, "name": "pairedToken", "type": "address"},
                        {"indexed": False, "name": "locker", "type": "address"},
                        {"indexed": False, "name": "mevModule", "type": "address"},
                        {
                            "indexed": False,
                            "name": "extensionsSupply",
                            "type": "uint256",
                        },
                        {"indexed": False, "name": "extensions", "type": "address[]"},
                    ],
                    "name": "TokenCreated",
                    "type": "event",
                }
            ]

        return abis
    except FileNotFoundError:
        print(f"❌ {ABI_FILENAME} not found. Please create it.")
        sys.exit(1)
    except json.JSONDecodeError as e:
        print(f"❌ Invalid JSON in {ABI_FILENAME}: {e}")
        sys.exit(1)


# Load ABIs with V4 support
ABIS = load_abis()
FACTORY_ABI = ABIS["factory_abi"]
TOKEN_CREATED_ABI = ABIS["token_created_abi"]
V4_TOKEN_CREATED_ABI = ABIS.get(
    "v4_token_created_abi", TOKEN_CREATED_ABI
)  # Fallback to V3 if not present


# ==============================================================================
# --- BLOCKCHAIN STATE PERSISTENCE ---
# ==============================================================================


async def load_last_checked_block():
    """Load last checked block from file"""
    try:
        async with blockchain_state_lock:
            if os.path.exists(BLOCKCHAIN_STATE_FILE):
                async with aiofiles.open(BLOCKCHAIN_STATE_FILE, "r") as f:
                    data = json.loads(await f.read())
                    return data.get("last_checked_block")
    except Exception as e:
        blockchain_logger.error(f"Error loading blockchain state: {e}")
    return None


async def save_last_checked_block(block_number):
    """Save last checked block to file"""
    try:
        async with blockchain_state_lock:
            data = {
                "last_checked_block": block_number,
                "last_updated": datetime.now().isoformat(),
            }
            async with aiofiles.open(BLOCKCHAIN_STATE_FILE, "w") as f:
                await f.write(json.dumps(data, indent=2))
    except Exception as e:
        blockchain_logger.error(f"Error saving blockchain state: {e}")


# ==============================================================================
# --- BUY RPC MONITORING ---
# ==============================================================================


async def check_buy_rpc_health():
    """Async function to check buy RPC health"""
    buy_rpc_url = CONFIG.get("blockchain", {}).get("buy_rpc_url")
    if not buy_rpc_url:
        return  # No buy RPC configured

    try:
        # Create aiohttp session for async requests
        timeout = aiohttp.ClientTimeout(total=5)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            # Prepare JSON-RPC request
            payload = {
                "jsonrpc": "2.0",
                "method": "eth_blockNumber",
                "params": [],
                "id": 1,
            }

            async with session.post(buy_rpc_url, json=payload) as response:
                if response.status == 200:
                    data = await response.json()
                    if "result" in data:
                        # RPC is healthy
                        with buy_rpc_lock:
                            if not buy_rpc_status["is_healthy"]:
                                # Was unhealthy, now recovered
                                print(
                                    f"\n{LogStyle.GREEN}✅ Buy RPC RECOVERED: {buy_rpc_url}{LogStyle.ENDC}"
                                )
                                rpc_monitor_logger.info(
                                    f"Buy RPC recovered: {buy_rpc_url}"
                                )
                            buy_rpc_status["is_healthy"] = True
                            buy_rpc_status["error_count"] = 0
                            buy_rpc_status["last_check"] = datetime.now()
                    else:
                        raise Exception(f"Invalid RPC response: {data}")
                else:
                    raise Exception(f"HTTP {response.status}")

    except Exception as e:
        with buy_rpc_lock:
            buy_rpc_status["error_count"] += 1
            buy_rpc_status["last_check"] = datetime.now()

            if buy_rpc_status["is_healthy"]:
                # First time going unhealthy
                buy_rpc_status["is_healthy"] = False
                print(
                    f"\n{LogStyle.BOLD}{LogStyle.RED}🚨 BUY RPC DOWN! {buy_rpc_url} - Error: {e}{LogStyle.ENDC}"
                )
                print(
                    f"{LogStyle.BOLD}{LogStyle.RED}🚨 AUTOBUY WILL FAIL! CHECK YOUR BUY RPC!{LogStyle.ENDC}"
                )
                rpc_monitor_logger.error(f"Buy RPC is DOWN: {buy_rpc_url} - Error: {e}")
            elif buy_rpc_status["error_count"] % 10 == 0:
                # Log every 10th error to avoid spam
                print(
                    f"\n{LogStyle.BOLD}{LogStyle.RED}🚨 BUY RPC STILL DOWN! ({buy_rpc_status['error_count']} consecutive errors){LogStyle.ENDC}"
                )
                rpc_monitor_logger.error(
                    f"Buy RPC still down after {buy_rpc_status['error_count']} checks"
                )


async def monitor_buy_rpc_loop():
    """Continuous loop to monitor buy RPC health"""
    buy_rpc_url = CONFIG.get("blockchain", {}).get("buy_rpc_url")
    if not buy_rpc_url:
        rpc_monitor_logger.info("No buy_rpc_url configured, skipping monitoring")
        return

    rpc_monitor_logger.info(f"Starting buy RPC monitoring for: {buy_rpc_url}")
    print(f"{LogStyle.CYAN}Starting buy RPC health monitoring...{LogStyle.ENDC}")

    # Initial check
    await check_buy_rpc_health()

    while True:
        try:
            # Check if test buy was completed
            with test_buy_lock:
                if test_buy_completed:
                    break

            # Wait 30 seconds between checks
            await asyncio.sleep(30)

            # Check RPC health
            await check_buy_rpc_health()

        except Exception as e:
            rpc_monitor_logger.error(
                f"Error in buy RPC monitor loop: {e}", exc_info=True
            )
            await asyncio.sleep(5)


def run_buy_rpc_monitor():
    """Thread function to run the async buy RPC monitor"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(monitor_buy_rpc_loop())
    except Exception as e:
        rpc_monitor_logger.error(f"Buy RPC monitor thread error: {e}", exc_info=True)
    finally:
        loop.close()


# ==============================================================================
# --- SPECIAL WALLETS HANDLING ---
# ==============================================================================


def get_blacklisted_usernames() -> List[str]:
    """Get list of blacklisted Farcaster usernames."""
    return [username.lower() for username in CONFIG.get("blacklisted_usernames", [])]


def is_username_blacklisted(username: str) -> bool:
    """Check if a Farcaster username is blacklisted."""
    if not username:
        return False

    # Remove @ if present and convert to lowercase
    clean_username = username.replace("@", "").lower()
    return clean_username in get_blacklisted_usernames()


def get_special_wallets() -> Dict[str, Dict]:
    """Get special wallets configuration from config."""
    default_special = {
        "0xd9acd656a5f1b519c9e76a2a6092265a74186e58": {
            "name": "Clanker Main Wallet",
            "check_fid_only": True,
        }
    }

    # Get from config or use default
    special_wallets = CONFIG.get("blockchain", {}).get(
        "special_wallets", default_special
    )

    # Normalize addresses to lowercase
    normalized = {}
    for address, settings in special_wallets.items():
        normalized[address.lower()] = settings

    return normalized


def is_special_wallet(address: str) -> bool:
    """Check if an address is a special wallet."""
    special_wallets = get_special_wallets()
    return address.lower() in special_wallets


def get_special_wallet_config(address: str) -> Optional[Dict]:
    """Get configuration for a special wallet."""
    special_wallets = get_special_wallets()
    return special_wallets.get(address.lower())


# ==============================================================================
# --- TEST MODE FUNCTIONS ---
# ==============================================================================


def get_test_mode_config():
    """Get test mode configuration."""
    default_config = {
        "enabled": False,
        "buy_amount_eth": 0.001,
        "gas_gwei": 10,
        "interface_to_test": "Bankr",
    }

    return CONFIG.get("test_mode", default_config)


def get_monitoring_mode_config():
    """Get monitoring mode configuration."""
    default_config = {
        "enabled": False,
    }

    return CONFIG.get("monitoring_mode", default_config)


def get_bankr_mode_config():
    """Get Bankr mode configuration."""
    default_config = {
        "enabled": False,
        "buy_amount_eth": 0.1,
        "gas_gwei": 50,
        "ticker_filter": "",  # Empty means buy all Bankr tokens
    }

    return CONFIG.get("bankr_mode", default_config)


# ==============================================================================
# --- AUTOBUY FUNCTIONS ---
# ==============================================================================


def get_autobuy_config():
    """Get autobuy configuration with defaults."""
    default_config = {
        "enabled": True,
        "min_followers": 10,
        "default_buy_amount_eth": 1.0,
        "high_follower_threshold": 500,
        "high_follower_buy_amount_eth": 2.0,
        "default_gas_gwei": 5,
        "medium_follower_threshold": 50,
        "high_follower_threshold_gas": 1000,
        "max_gas_gwei": 100,
        "slippage": 100,
        "mega_follower_threshold": 10000,
        "mega_follower_gas_gwei": 750,
        "mega_follower_max_previous_tokens": 2,
        "mega_follower_buy_amount_eth": 3.0,
        # New 50k+ follower settings
        "ultra_follower_threshold": 50000,
        "ultra_follower_gas_gwei": 1000,
        "ultra_follower_buy_amount_eth": 5.0,
        "ultra_follower_count_test_tokens": True,
        "ultra_follower_unlimited_tokens": True,
    }

    return CONFIG.get("autobuy", default_config)


def calculate_gas_price(follower_count: int) -> int:
    """Calculate gas price based on follower count."""
    autobuy_config = get_autobuy_config()

    # Special case for 50k+ followers
    if follower_count >= autobuy_config.get("ultra_follower_threshold", 50000):
        return autobuy_config.get("ultra_follower_gas_gwei", 1000)
    # Special case for 10k+ followers
    elif follower_count >= autobuy_config.get("mega_follower_threshold", 10000):
        return autobuy_config.get("mega_follower_gas_gwei", 750)
    elif follower_count >= autobuy_config["high_follower_threshold_gas"]:
        return autobuy_config["max_gas_gwei"]
    elif follower_count >= autobuy_config["medium_follower_threshold"]:
        # Linear interpolation between default and max
        ratio = (follower_count - autobuy_config["medium_follower_threshold"]) / (
            autobuy_config["high_follower_threshold_gas"]
            - autobuy_config["medium_follower_threshold"]
        )
        gas_range = autobuy_config["max_gas_gwei"] - autobuy_config["default_gas_gwei"]
        return int(autobuy_config["default_gas_gwei"] + (gas_range * ratio))
    else:
        return autobuy_config["default_gas_gwei"]


def calculate_buy_amount(follower_count: int) -> float:
    """Calculate buy amount based on follower count."""
    autobuy_config = get_autobuy_config()

    # Check for ultra followers first (50k+)
    if follower_count >= autobuy_config.get("ultra_follower_threshold", 50000):
        return autobuy_config.get("ultra_follower_buy_amount_eth", 5.0)
    # Check for mega followers (10k+)
    elif follower_count >= autobuy_config.get("mega_follower_threshold", 10000):
        return autobuy_config.get("mega_follower_buy_amount_eth", 3.0)
    elif follower_count >= autobuy_config["high_follower_threshold"]:
        return autobuy_config["high_follower_buy_amount_eth"]
    else:
        return autobuy_config["default_buy_amount_eth"]


async def execute_autobuy(
    token_address: str,
    token_symbol: str,
    follower_count: int,
    username: str,
    fid: str,
    is_test_buy: bool = False,
    protocol_version: str = "v3",
    pool_data: dict = None,
):
    """Execute autobuy for a token with protocol support."""
    global test_buy_completed

    if not PRIVATE_KEY:
        autobuy_logger.error("No private key loaded, skipping autobuy")
        return

    # Check buy RPC health before attempting
    with buy_rpc_lock:
        if not buy_rpc_status["is_healthy"]:
            autobuy_logger.error(
                f"Buy RPC is DOWN! Skipping autobuy for {token_symbol}"
            )
            print(
                f"\n{LogStyle.BOLD}{LogStyle.RED}❌ AUTOBUY FAILED: Buy RPC is DOWN!{LogStyle.ENDC}"
            )
            return

    # Get autobuy config
    autobuy_config = get_autobuy_config()

    # Check if this is a Bankr mode buy
    bankr_config = get_bankr_mode_config()
    is_bankr_mode = (
        bankr_config["enabled"] and username == "bankr_mode" and fid == "bankr_mode"
    )

    # Get V4 specific configurations
    v4_gas_config = autobuy_config.get(
        "v4_gas_config",
        {"gas_price_gwei": 10, "gas_limit": 1500000},
    )

    v4_bid_config = autobuy_config.get(
        "v4_bid_config",
        {
            "default_bid_units": 1,
            "txs_per_block": 2,
            "follower_tiers": [
                {"min_followers": 500, "bid_units": 2},
                {"min_followers": 10000, "bid_units": 3},
                {"min_followers": 50000, "bid_units": 5},
            ],
        },
    )

    # Get appropriate config based on mode
    if is_bankr_mode:
        # Use Bankr mode settings
        gas_price = bankr_config["gas_gwei"]
        buy_amount = bankr_config["buy_amount_eth"]

        # For Bankr mode, use special bid config if specified
        if protocol_version == "v4" and bankr_config.get("v4_bid_units"):
            v4_bid_config = {
                "default_bid_units": bankr_config["v4_bid_units"],
                "txs_per_block": bankr_config.get("v4_txs_per_block", 3),
                "follower_tiers": [],  # No tiers for Bankr mode
            }

        autobuy_logger.info(
            f"💎 BANKR MODE BUY ({protocol_version.upper()}) for {token_symbol}"
        )
        print(
            f"\n{LogStyle.BOLD}{LogStyle.YELLOW}💎 BANKR MODE: Buying {buy_amount} ETH of {token_symbol} at {gas_price} gwei ({protocol_version.upper()}){LogStyle.ENDC}"
        )
    elif is_test_buy:
        test_config = get_test_mode_config()
        # For test buys, use test gas for V3, but V4 config gas for V4
        if protocol_version == "v4":
            gas_price = v4_gas_config.get("gas_price_gwei", 10)
        else:
            gas_price = test_config["gas_gwei"]
        buy_amount = test_config["buy_amount_eth"]

        autobuy_logger.info(
            f"🧪 TEST MODE BUY ({protocol_version.upper()}) for {token_symbol} by {username} (FID: {fid})"
        )
        print(
            f"\n{LogStyle.BOLD}{LogStyle.YELLOW}🧪 TEST MODE: Buying {buy_amount} ETH of {token_symbol} at {gas_price} gwei ({protocol_version.upper()}){LogStyle.ENDC}"
        )
    else:
        if not autobuy_config["enabled"]:
            autobuy_logger.info("Autobuy is disabled in config")
            return

        # Check minimum followers
        if follower_count < autobuy_config["min_followers"]:
            autobuy_logger.info(
                f"Skipping autobuy for {token_symbol} - only {follower_count} followers (min: {autobuy_config['min_followers']})"
            )
            return

        # Calculate buy amount (same for all protocols)
        buy_amount = calculate_buy_amount(follower_count)

        # Calculate gas price based on protocol
        if protocol_version == "v4":
            # V4 uses fixed gas price from config
            gas_price = v4_gas_config.get("gas_price_gwei", 10)

            # Calculate bid units for V4
            bid_units = 1  # Default
            for tier in v4_bid_config.get("follower_tiers", []):
                if follower_count >= tier["min_followers"]:
                    bid_units = tier["bid_units"]

            gas_tier_info = f" (V4: {gas_price} gwei, {bid_units} bid units)"
        else:
            # V3 uses calculated gas based on follower count
            gas_price = calculate_gas_price(follower_count)
            # Add tier info for logging
            if follower_count >= autobuy_config.get("ultra_follower_threshold", 50000):
                gas_tier_info = " (50K+ TIER)"
            elif follower_count >= autobuy_config.get("mega_follower_threshold", 10000):
                gas_tier_info = " (10K+ TIER)"
            elif follower_count >= autobuy_config["high_follower_threshold"]:
                gas_tier_info = " (HIGH TIER)"
            else:
                gas_tier_info = ""

        autobuy_logger.info(
            f"🎯 AUTOBUY TRIGGERED ({protocol_version.upper()}) for {token_symbol} by {username} (FID: {fid})"
        )
        autobuy_logger.info(
            f"Parameters: {buy_amount} ETH, {gas_price} gwei{gas_tier_info}, {follower_count} followers"
        )

        print(
            f"\n{LogStyle.BOLD}{LogStyle.CYAN}🎯 AUTOBUY ({protocol_version.upper()}): Buying {buy_amount} ETH of {token_symbol} at {gas_price} gwei{gas_tier_info}{LogStyle.ENDC}"
        )

    try:
        # Use buy_rpc_url if configured, otherwise fall back to regular RPC
        buy_rpc_url = CONFIG.get("blockchain", {}).get(
            "buy_rpc_url", CONFIG["blockchain"]["rpc_url"]
        )

        # Select appropriate aggregator based on protocol
        if protocol_version == "v4":
            aggregator = uniswapv4_aggregator

            # Execute V4 buy with fixed gas config and follower-based bidding
            result = await aggregator.buy_async(
                private_key=PRIVATE_KEY,
                amount_eth=buy_amount,
                token_address=token_address,
                slippage=100,  # Always 100% for safety
                buy_rpc_url=buy_rpc_url,
                gas_price_gwei=gas_price,
                pool_data=pool_data,
                v4_gas_config=v4_gas_config,
                follower_count=follower_count,
                v4_bid_config=v4_bid_config,
            )
        else:
            # V3 buy
            aggregator = uniswapv3_aggregator

            result = await aggregator.buy_async(
                private_key=PRIVATE_KEY,
                amount_eth=buy_amount,
                token_address=token_address,
                slippage=100,  # Always 100% for safety
                buy_rpc_url=buy_rpc_url,
                gas_price_gwei=gas_price,
            )

        if result.get("status") == "success":
            tokens_received = result.get("received", "0")
            tx_hash = result.get("hash", "")

            if is_test_buy:
                autobuy_logger.info(
                    f"✅ TEST BUY SUCCESS ({protocol_version.upper()}): {token_symbol} - Received {tokens_received} tokens - TX: {tx_hash}"
                )
                print(
                    f"{LogStyle.BOLD}{LogStyle.GREEN}✅ TEST BUY SUCCESS ({protocol_version.upper()}): Received {tokens_received} {token_symbol}{LogStyle.ENDC}"
                )
                print(f"   TX: {tx_hash}")

                # Show additional V4 info if applicable
                if protocol_version == "v4":
                    blocks_tried = result.get("blocks_tried", 0)
                    bid_units = result.get("bid_units", 1)
                    print(f"   Blocks tried: {blocks_tried}")
                    print(f"   Bid units: {bid_units}")

                print(
                    f"\n{LogStyle.BOLD}{LogStyle.YELLOW}🧪 TEST MODE COMPLETE - Exiting script...{LogStyle.ENDC}"
                )

                # Mark test buy as completed and exit
                with test_buy_lock:
                    test_buy_completed = True

                # Give a moment for logs to flush
                await asyncio.sleep(2)
                sys.exit(0)
            else:
                if is_bankr_mode:
                    autobuy_logger.info(
                        f"✅ BANKR MODE BUY SUCCESS ({protocol_version.upper()}): {token_symbol} - Received {tokens_received} tokens - TX: {tx_hash}"
                    )
                    print(
                        f"{LogStyle.BOLD}{LogStyle.GREEN}✅ BANKR MODE BUY SUCCESS ({protocol_version.upper()}): Received {tokens_received} {token_symbol}{LogStyle.ENDC}"
                    )
                else:
                    autobuy_logger.info(
                        f"✅ AUTOBUY SUCCESS ({protocol_version.upper()}): {token_symbol} - Received {tokens_received} tokens - TX: {tx_hash}"
                    )
                    print(
                        f"{LogStyle.BOLD}{LogStyle.GREEN}✅ AUTOBUY SUCCESS ({protocol_version.upper()}): Received {tokens_received} {token_symbol}{LogStyle.ENDC}"
                    )
                print(f"   TX: {tx_hash}")

                # Show additional V4 info if applicable
                if protocol_version == "v4":
                    blocks_tried = result.get("blocks_tried", 0)
                    bid_units = result.get("bid_units", 1)
                    bid_amount_eth = result.get("bid_amount_eth", "N/A")
                    print(f"   Succeeded after {blocks_tried} blocks")
                    print(f"   Bid: {bid_units} units ({bid_amount_eth} ETH)")

            # Log to autobuy history
            autobuy_history = {
                "timestamp": datetime.now().isoformat(),
                "protocol": protocol_version,
                "token_address": token_address,
                "token_symbol": token_symbol,
                "username": username,
                "fid": fid,
                "follower_count": follower_count,
                "amount_eth": buy_amount,
                "gas_gwei": gas_price,
                "tokens_received": tokens_received,
                "tx_hash": tx_hash,
                "status": "success",
                "test_mode": is_test_buy,
            }

            # Add Bankr mode flag if applicable
            if is_bankr_mode:
                autobuy_history["bankr_mode"] = True

            # Add V4 specific data if available
            if protocol_version == "v4":
                autobuy_history["blocks_tried"] = result.get("blocks_tried", 0)
                autobuy_history["v4_gas_config"] = v4_gas_config
                autobuy_history["v4_bid_units"] = result.get("bid_units", 1)
                autobuy_history["v4_bid_amount_eth"] = result.get(
                    "bid_amount_eth", "N/A"
                )

            # Save to autobuy history file
            await save_autobuy_history_async(autobuy_history)

        else:
            error = result.get("error", "Unknown error")
            blocks_tried = result.get("blocks_tried", 0)
            bid_units = result.get("bid_units", 1) if protocol_version == "v4" else None

            if is_test_buy:
                autobuy_logger.error(
                    f"❌ TEST BUY FAILED ({protocol_version.upper()}): {token_symbol} - {error}"
                )
                print(
                    f"{LogStyle.BOLD}{LogStyle.RED}❌ TEST BUY FAILED ({protocol_version.upper()}): {error}{LogStyle.ENDC}"
                )
            elif is_bankr_mode:
                autobuy_logger.error(
                    f"❌ BANKR MODE BUY FAILED ({protocol_version.upper()}): {token_symbol} - {error}"
                )
                print(
                    f"{LogStyle.BOLD}{LogStyle.RED}❌ BANKR MODE BUY FAILED ({protocol_version.upper()}): {error}{LogStyle.ENDC}"
                )
            else:
                autobuy_logger.error(
                    f"❌ AUTOBUY FAILED ({protocol_version.upper()}): {token_symbol} - {error}"
                )
                print(
                    f"{LogStyle.BOLD}{LogStyle.RED}❌ AUTOBUY FAILED ({protocol_version.upper()}): {error}{LogStyle.ENDC}"
                )

            if protocol_version == "v4" and blocks_tried > 0:
                print(
                    f"   Failed after {blocks_tried} blocks with {bid_units} bid units"
                )

    except Exception as e:
        if is_test_buy:
            autobuy_logger.error(
                f"❌ TEST BUY ERROR ({protocol_version.upper()}) for {token_symbol}: {e}",
                exc_info=True,
            )
            print(
                f"{LogStyle.BOLD}{LogStyle.RED}❌ TEST BUY ERROR ({protocol_version.upper()}): {e}{LogStyle.ENDC}"
            )
        elif is_bankr_mode:
            autobuy_logger.error(
                f"❌ BANKR MODE BUY ERROR ({protocol_version.upper()}) for {token_symbol}: {e}",
                exc_info=True,
            )
            print(
                f"{LogStyle.BOLD}{LogStyle.RED}❌ BANKR MODE BUY ERROR ({protocol_version.upper()}): {e}{LogStyle.ENDC}"
            )
        else:
            autobuy_logger.error(
                f"❌ AUTOBUY ERROR ({protocol_version.upper()}) for {token_symbol}: {e}",
                exc_info=True,
            )
            print(
                f"{LogStyle.BOLD}{LogStyle.RED}❌ AUTOBUY ERROR ({protocol_version.upper()}): {e}{LogStyle.ENDC}"
            )


def save_autobuy_history(history_entry: dict):
    """Save autobuy history to file."""
    history_file = os.path.join("dbs", "autobuy_history.json")

    try:
        # Load existing history
        if os.path.exists(history_file):
            with open(history_file, "r", encoding="utf-8") as f:
                history = json.load(f)
        else:
            history = []

        # Add new entry
        history.append(history_entry)

        # Save updated history
        with open(history_file, "w", encoding="utf-8") as f:
            json.dump(history, f, indent=2, ensure_ascii=False)

    except Exception as e:
        autobuy_logger.error(f"Failed to save autobuy history: {e}")


async def save_autobuy_history_async(history_entry: dict):
    """Save autobuy history to file asynchronously."""
    history_file = os.path.join("dbs", "autobuy_history.json")

    try:
        # Load existing history
        if os.path.exists(history_file):
            async with aiofiles.open(history_file, "r", encoding="utf-8") as f:
                history = json.loads(await f.read())
        else:
            history = []

        # Add new entry
        history.append(history_entry)

        # Save updated history
        async with aiofiles.open(history_file, "w", encoding="utf-8") as f:
            await f.write(json.dumps(history, indent=2, ensure_ascii=False))

    except Exception as e:
        autobuy_logger.error(f"Failed to save autobuy history: {e}")


# ==============================================================================
# --- SEEN TRACKING FUNCTIONS ---
# ==============================================================================


def load_seen_fids() -> Dict[str, int]:
    """Load seen FID token counts from seen_fids.json"""
    global seen_fids

    if os.path.exists(SEEN_FIDS_FILENAME):
        try:
            with open(SEEN_FIDS_FILENAME, "r", encoding="utf-8") as f:
                data = json.load(f)
                with seen_lock:
                    seen_fids = data
                main_logger.info(f"Loaded {len(data)} FIDs from {SEEN_FIDS_FILENAME}")
                return data
        except Exception as e:
            main_logger.error(f"Failed to load seen FIDs data: {e}")
    else:
        # Create empty file if it doesn't exist
        save_seen_fids()
        main_logger.info(f"Created new {SEEN_FIDS_FILENAME}")
    return {}


def save_seen_fids() -> None:
    """Save seen FID token counts to seen_fids.json"""
    try:
        with seen_lock:
            with open(SEEN_FIDS_FILENAME, "w", encoding="utf-8") as f:
                json.dump(seen_fids, f, indent=2, ensure_ascii=False)
        main_logger.debug("Saved seen FIDs data")
    except Exception as e:
        main_logger.error(f"Failed to save seen FIDs data: {e}")


def load_seen_wallets() -> Dict[str, int]:
    """Load seen wallet token counts from seen_wallets.json"""
    global seen_wallets

    if os.path.exists(SEEN_WALLETS_FILENAME):
        try:
            with open(SEEN_WALLETS_FILENAME, "r", encoding="utf-8") as f:
                data = json.load(f)
                with seen_lock:
                    seen_wallets = data
                main_logger.info(
                    f"Loaded {len(data)} wallets from {SEEN_WALLETS_FILENAME}"
                )
                return data
        except Exception as e:
            main_logger.error(f"Failed to load seen wallets data: {e}")
    else:
        # Create empty file if it doesn't exist
        save_seen_wallets()
        main_logger.info(f"Created new {SEEN_WALLETS_FILENAME}")
    return {}


def save_seen_wallets() -> None:
    """Save seen wallet token counts to seen_wallets.json"""
    try:
        with seen_lock:
            with open(SEEN_WALLETS_FILENAME, "w", encoding="utf-8") as f:
                json.dump(seen_wallets, f, indent=2, ensure_ascii=False)
        main_logger.debug("Saved seen wallets data")
    except Exception as e:
        main_logger.error(f"Failed to save seen wallets data: {e}")


def is_test_token(name: str, symbol: str) -> bool:
    """Check if a token is a test token based on configured keywords."""
    test_keywords = CONFIG.get(
        "test_token_keywords",
        [
            "test",
            "tst",
            "testing",
            "test_",
            "test-",
            "_test",
            "-test",
            "testtoken",
            "test1",
            "test2",
            "test3",
            "demo",
            "example",
        ],
    )

    # Convert to lowercase for comparison
    name_lower = name.lower()
    symbol_lower = symbol.lower()

    for keyword in test_keywords:
        keyword_lower = keyword.lower()
        if keyword_lower in name_lower or keyword_lower in symbol_lower:
            return True

    return False


def check_and_update_seen(
    fid: Optional[str],
    wallet: str,
    is_test: bool = False,
    is_special_wallet: bool = False,
    follower_count: int = 0,
) -> Tuple[bool, bool, Dict[str, any]]:
    """
    Check if FID/wallet should be skipped and update counts.
    Returns (should_skip_fid, should_skip_wallet, counts_dict).
    Only updates counts if not a test token (unless 50k+ followers).
    counts_dict contains: {fid_count, wallet_count, fid_previous, wallet_previous}

    If is_special_wallet is True, wallet checking is skipped entirely.
    If follower_count >= 50000, test tokens are counted and no limit is applied.
    If follower_count >= 10000, allows up to 2 previous tokens.
    """
    wallet_lower = wallet.lower()

    # Get the follower thresholds from config
    autobuy_config = get_autobuy_config()
    mega_follower_threshold = autobuy_config.get("mega_follower_threshold", 10000)
    mega_follower_max_previous = autobuy_config.get(
        "mega_follower_max_previous_tokens", 2
    )
    ultra_follower_threshold = autobuy_config.get("ultra_follower_threshold", 50000)
    ultra_follower_count_test = autobuy_config.get(
        "ultra_follower_count_test_tokens", True
    )
    ultra_follower_unlimited = autobuy_config.get(
        "ultra_follower_unlimited_tokens", True
    )

    is_ultra_follower = follower_count >= ultra_follower_threshold
    is_mega_follower = follower_count >= mega_follower_threshold

    # For 50k+ followers, we count test tokens too
    should_count = not is_test or (is_ultra_follower and ultra_follower_count_test)

    with seen_lock:
        # Check FID
        fid_previous = (
            seen_fids.get(fid, 0)
            if fid and fid != "Unknown" and fid.lower() != "undefined"
            else 0
        )
        fid_count = fid_previous
        should_skip_fid = False

        if fid and fid != "Unknown":
            # Modified logic for ultra followers
            if is_ultra_follower and ultra_follower_unlimited:
                # No limit for 50k+ followers
                should_skip_fid = False
            elif is_mega_follower:
                # Allow up to 2 previous tokens for 10k+ followers
                if fid_previous > mega_follower_max_previous:
                    should_skip_fid = True
            else:
                # Normal logic: skip if 1 or more previous tokens
                if fid_previous >= 1:
                    should_skip_fid = True

            # Update FID count if we should count this token
            if should_count:
                fid_count = fid_previous + 1
                seen_fids[fid] = fid_count

        # Check wallet (skip this check for special wallets)
        wallet_previous = seen_wallets.get(wallet_lower, 0)
        wallet_count = wallet_previous
        should_skip_wallet = False  # Default to not skipping

        if not is_special_wallet:
            # Modified logic for ultra followers
            if is_ultra_follower and ultra_follower_unlimited:
                # No limit for 50k+ followers
                should_skip_wallet = False
            elif is_mega_follower:
                # Allow up to 2 previous tokens for 10k+ followers
                should_skip_wallet = wallet_previous > mega_follower_max_previous
            else:
                # Normal logic: skip if 1 or more previous tokens
                should_skip_wallet = wallet_previous >= 1

        # Update wallet count if we should count this token
        if should_count:
            wallet_count = wallet_previous + 1
            seen_wallets[wallet_lower] = wallet_count

    # Save updated data only if we counted this token
    if should_count:
        save_seen_fids()
        save_seen_wallets()

    counts = {
        "fid_count": fid_count,
        "wallet_count": wallet_count,
        "fid_previous": fid_previous,
        "wallet_previous": wallet_previous,
    }

    return should_skip_fid, should_skip_wallet, counts


# ==============================================================================
# --- FILE OPERATIONS ---
# ==============================================================================


def load_last_checked() -> dict:
    """Load last checked timestamps"""
    if os.path.exists(LAST_CHECKED_FILENAME):
        try:
            with open(LAST_CHECKED_FILENAME, "r", encoding="utf-8") as f:
                data = json.load(f)
                main_logger.debug(f"Loaded last checked data: {data}")
                return data
        except Exception as e:
            main_logger.error(f"Failed to load last checked data: {e}")
    return {"last_followings_check": None, "last_wallets_check": None}


def save_last_checked(data: dict) -> None:
    """Save last checked timestamps"""
    try:
        with open(LAST_CHECKED_FILENAME, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2, ensure_ascii=False)
        main_logger.debug("Saved last checked data")
    except Exception as e:
        main_logger.error(f"Failed to save last checked data: {e}")


def load_tracked_data() -> bool:
    """Load existing tracked data from JSON file if it exists."""
    global tracked_users_data, is_farcaster_synced

    if os.path.exists(OUTPUT_FILENAME):
        try:
            with open(OUTPUT_FILENAME, "r", encoding="utf-8") as f:
                data = json.load(f)
                with data_lock:
                    tracked_users_data = data
                    is_farcaster_synced = True
                print(
                    f"{LogStyle.GREEN}✅ Loaded {len(data):,} tracked users from {OUTPUT_FILENAME}{LogStyle.ENDC}"
                )
                main_logger.info(f"Loaded {len(data)} tracked users from file")

                # Log all unique FIDs
                unique_fids = set()
                for user_data in data.values():
                    if "fid" in user_data:
                        unique_fids.add(user_data["fid"])
                main_logger.info(f"Tracking {len(unique_fids)} unique FIDs")

                return True
        except (IOError, json.JSONDecodeError) as e:
            print(
                f"{LogStyle.YELLOW}⚠️ Could not load {OUTPUT_FILENAME}: {e}{LogStyle.ENDC}"
            )
            main_logger.error(f"Failed to load tracked data: {e}")
    return False


def save_tracked_data(data: dict) -> None:
    """Saves the tracked user data to the JSON file."""
    try:
        with open(OUTPUT_FILENAME, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=4, ensure_ascii=False)
        main_logger.info(f"Saved {len(data)} users to {OUTPUT_FILENAME}")
    except IOError as e:
        print(
            f"{LogStyle.RED}❌ Failed to write to file {OUTPUT_FILENAME}: {e}{LogStyle.ENDC}"
        )
        main_logger.error(f"Failed to save tracked data: {e}")


# ==============================================================================
# --- ASYNC FARCASTER API FUNCTIONS ---
# ==============================================================================


async def get_user_full_data_async(
    session: aiohttp.ClientSession, username: str
) -> Optional[dict]:
    """Async version of get_user_full_data"""
    url = f"{CONFIG['farcaster']['api_base_url']}/user-by-username?username={username}"

    try:
        farcaster_logger.debug(f"Fetching user data for {username}")

        # Rate limit before making request
        async with farcaster_rate_limiter:
            async with session.get(
                url,
                timeout=aiohttp.ClientTimeout(
                    total=CONFIG["farcaster"]["request_timeout"]
                ),
            ) as response:
                # Handle 404 separately - user doesn't exist
                if response.status == 404:
                    farcaster_logger.error(f"HTTP error fetching {username}: 404")
                    return None  # Return None but don't raise exception

                response.raise_for_status()
                data = await response.json()

                result = data.get("result", {})
                user = result.get("user")
                extras = result.get("extras", {})

                if not user:
                    farcaster_logger.warning(f"No user data returned for {username}")
                    return None

                if "fid" not in user:
                    farcaster_logger.warning(f"User {username} missing FID")
                    return None

                if "followerCount" not in user:
                    farcaster_logger.warning(f"User {username} missing followerCount")
                    return None

                # Extract all wallets
                wallets = []

                # Add custody address if present
                if "custodyAddress" in extras and extras["custodyAddress"]:
                    wallets.append(extras["custodyAddress"].lower())

                # Add all ETH wallets
                for wallet in extras.get("ethWallets", []):
                    if wallet:
                        wallets.append(wallet.lower())

                # Remove duplicates while preserving order
                seen = set()
                unique_wallets = []
                for wallet in wallets:
                    if wallet not in seen:
                        seen.add(wallet)
                        unique_wallets.append(wallet)

                farcaster_logger.debug(
                    f"Successfully fetched {username}: FID={user['fid']}, {len(unique_wallets)} wallets"
                )

                return {
                    "fid": str(user["fid"]),
                    "username": user["username"],
                    "followerCount": user["followerCount"],
                    "wallets": unique_wallets,
                }

    except asyncio.TimeoutError:
        farcaster_logger.error(f"Timeout fetching {username}")
        raise  # Re-raise to be counted as API failure
    except aiohttp.ClientResponseError as e:
        if e.status == 404:
            farcaster_logger.error(f"HTTP error fetching {username}: 404")
            return None  # 404 is normal, don't count as API failure
        farcaster_logger.error(f"HTTP error fetching {username}: {e.status}")
        raise  # Re-raise other HTTP errors
    except Exception as e:
        farcaster_logger.error(f"Unexpected error fetching {username}: {e}")
        raise  # Re-raise to be counted as API failure


async def get_all_followings_async(
    session: aiohttp.ClientSession, fid: int, username: str
) -> List[dict]:
    """Async version of get_all_followings"""
    all_following_users = []
    cursor = None
    page = 1

    farcaster_logger.debug(f"Fetching followings for {username} (FID: {fid})")

    while True:
        url = f"{CONFIG['farcaster']['api_base_url']}/following?fid={fid}&limit={CONFIG['farcaster']['pagination_limit']}"
        if cursor:
            url += f"&cursor={cursor}"

        try:
            # Rate limit before making request
            async with farcaster_rate_limiter:
                async with session.get(
                    url,
                    timeout=aiohttp.ClientTimeout(
                        total=CONFIG["farcaster"]["request_timeout"]
                    ),
                ) as response:
                    response.raise_for_status()
                    data = await response.json()

                    users = data.get("result", {}).get("users", [])
                    if not users:
                        break

                    all_following_users.extend(users)
                    farcaster_logger.debug(
                        f"Page {page} for {username}: {len(users)} users"
                    )

                    next_data = data.get("next")
                    if next_data and "cursor" in next_data and next_data["cursor"]:
                        cursor = next_data["cursor"]
                        page += 1
                        await asyncio.sleep(0.05)  # Small delay between pages
                    else:
                        break
        except Exception as e:
            farcaster_logger.error(f"Error fetching followings for {username}: {e}")
            break

    farcaster_logger.info(
        f"Retrieved {len(all_following_users)} followings for {username}"
    )
    return all_following_users


# ==============================================================================
# --- FARCASTER TRACKER THREAD FUNCTIONS ---
# ==============================================================================


def extract_username_from_url(url: str) -> Optional[str]:
    """Extracts the username from a Farcaster profile URL."""
    match = re.search(r"farcaster\.xyz/([^/]+)", url)
    if match:
        return match.group(1)
    return None


def needs_wallet_update(username: str) -> bool:
    """Check if a user's wallet data needs to be updated."""
    with data_lock:
        if username not in tracked_users_data:
            return True

        user_data = tracked_users_data[username]
        last_update = user_data.get("lastWalletUpdate")

        if not last_update:
            return True

        # Parse the timestamp and check if it's older than the configured interval
        try:
            last_update_time = datetime.fromisoformat(last_update)
            if datetime.now() - last_update_time > timedelta(
                seconds=CONFIG["farcaster"]["wallet_refresh_interval"]
            ):
                return True
        except:
            return True

        return False


def get_user_full_data(username: str) -> Optional[dict]:
    """Fetches the full user object including wallets for a given username."""
    url = f"{CONFIG['farcaster']['api_base_url']}/user-by-username?username={username}"

    try:
        farcaster_logger.debug(f"Fetching user data for {username}")
        response = requests.get(url, timeout=CONFIG["farcaster"]["request_timeout"])
        response.raise_for_status()
        data = response.json()
        result = data.get("result", {})
        user = result.get("user")
        extras = result.get("extras", {})

        if not user:
            farcaster_logger.warning(f"No user data returned for {username}")
            return None

        if "fid" not in user:
            farcaster_logger.warning(f"User {username} missing FID")
            return None

        if "followerCount" not in user:
            farcaster_logger.warning(f"User {username} missing followerCount")
            return None

        # Extract all wallets
        wallets = []

        # Add custody address if present
        if "custodyAddress" in extras and extras["custodyAddress"]:
            wallets.append(extras["custodyAddress"].lower())

        # Add all ETH wallets
        for wallet in extras.get("ethWallets", []):
            if wallet:
                wallets.append(wallet.lower())

        # Remove duplicates while preserving order
        seen = set()
        unique_wallets = []
        for wallet in wallets:
            if wallet not in seen:
                seen.add(wallet)
                unique_wallets.append(wallet)

        farcaster_logger.debug(
            f"Successfully fetched {username}: FID={user['fid']}, {len(unique_wallets)} wallets"
        )

        return {
            "fid": str(user["fid"]),
            "username": user["username"],
            "followerCount": user["followerCount"],
            "wallets": unique_wallets,
        }

    except requests.exceptions.Timeout:
        farcaster_logger.error(f"Timeout fetching {username}")
    except requests.exceptions.HTTPError as e:
        error_msg = (
            f"HTTP {e.response.status_code}" if hasattr(e, "response") else str(e)
        )
        farcaster_logger.error(f"HTTP error fetching {username}: {error_msg}")
    except requests.exceptions.RequestException as e:
        farcaster_logger.error(f"Request error fetching {username}: {e}")
    except Exception as e:
        farcaster_logger.error(f"Unexpected error fetching {username}: {e}")

    return None


def get_all_followings(fid: int, username: str) -> List[dict]:
    """Fetches all users that a given FID is following, handling pagination."""
    all_following_users = []
    cursor = None
    page = 1

    farcaster_logger.debug(f"Fetching followings for {username} (FID: {fid})")

    while True:
        url = f"{CONFIG['farcaster']['api_base_url']}/following?fid={fid}&limit={CONFIG['farcaster']['pagination_limit']}"
        if cursor:
            url += f"&cursor={cursor}"

        try:
            response = requests.get(url, timeout=CONFIG["farcaster"]["request_timeout"])
            response.raise_for_status()
            data = response.json()

            users = data.get("result", {}).get("users", [])
            if not users:
                break

            all_following_users.extend(users)
            farcaster_logger.debug(f"Page {page} for {username}: {len(users)} users")

            next_data = data.get("next")
            if next_data and "cursor" in next_data and next_data["cursor"]:
                cursor = next_data["cursor"]
                page += 1
                time.sleep(0.1)
            else:
                break
        except requests.exceptions.RequestException as e:
            farcaster_logger.error(f"Error fetching followings for {username}: {e}")
            break

    farcaster_logger.info(
        f"Retrieved {len(all_following_users)} followings for {username}"
    )
    return all_following_users


async def run_farcaster_tracking_cycle_async():
    """Async version of Farcaster tracking cycle"""
    global tracked_users_data, is_farcaster_synced

    # Create connection pool with higher limits
    connector = aiohttp.TCPConnector(limit=100, limit_per_host=2)
    timeout = aiohttp.ClientTimeout(total=30)

    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        while True:
            try:
                # Check if test buy was completed
                with test_buy_lock:
                    if test_buy_completed:
                        break

                last_checked = load_last_checked()

                # Check if we need to run followings update
                last_followings = last_checked.get("last_followings_check")
                if last_followings:
                    try:
                        last_time = datetime.fromisoformat(last_followings)
                        time_until_next = (
                            last_time
                            + timedelta(seconds=CONFIG["farcaster"]["check_interval"])
                            - datetime.now()
                        ).total_seconds()
                        if time_until_next > 0:
                            print(
                                f"{LogStyle.CYAN}Next followings check in {int(time_until_next)}s{LogStyle.ENDC}"
                            )
                            farcaster_logger.info(
                                f"Sleeping for {int(time_until_next)}s until next check"
                            )

                            # Use async sleep with periodic checks
                            for i in range(int(time_until_next)):
                                await asyncio.sleep(1)
                                # Check if test buy was completed during sleep
                                with test_buy_lock:
                                    if test_buy_completed:
                                        return
                                if i % 30 == 0 and i > 0:  # Log every 30 seconds
                                    print(
                                        f"{LogStyle.CYAN}Sleeping... {int(time_until_next - i)}s remaining{LogStyle.ENDC}"
                                    )
                    except Exception as e:
                        farcaster_logger.error(
                            f"Error calculating next check time: {e}"
                        )

                print(
                    f"\n{LogStyle.BLUE}Starting Farcaster sync cycle...{LogStyle.ENDC}"
                )
                farcaster_logger.info("Starting new Farcaster sync cycle")

                # Start fresh for user collection
                temp_tracked_users_data = {}

                seed_usernames = [
                    extract_username_from_url(url)
                    for url in CONFIG["farcaster"]["seed_urls"]
                ]
                seed_usernames = [u for u in seed_usernames if u]

                farcaster_logger.info(f"Processing {len(seed_usernames)} seed users")

                # ==============================================
                # PHASE 1: Build complete list of users to track
                # ==============================================
                print(
                    f"{LogStyle.CYAN}Phase 1: Collecting all users to track...{LogStyle.ENDC}"
                )

                all_users_to_track = {}

                # First, add seed users to tracking list
                for username in seed_usernames:
                    if username:
                        all_users_to_track[username] = {"needs_fetch": True}

                # Get followings for each seed user concurrently
                seed_fids = {}
                seed_user_tasks = []
                seed_user_api_failures = 0  # Track only real API failures (not 404s)

                for username in seed_usernames:
                    print(f"Getting followings for {username}...")
                    # Get basic user info for seed users
                    url = f"{CONFIG['farcaster']['api_base_url']}/user-by-username?username={username}"
                    seed_user_tasks.append(session.get(url))

                # Execute all seed user requests concurrently
                seed_responses = await asyncio.gather(
                    *seed_user_tasks, return_exceptions=True
                )

                for username, response in zip(seed_usernames, seed_responses):
                    if isinstance(response, Exception):
                        farcaster_logger.error(
                            f"Failed to get info for seed user {username}: {response}"
                        )
                        seed_user_api_failures += 1
                        continue

                    try:
                        # Check for HTTP errors
                        if hasattr(response, "status"):
                            if response.status == 404:
                                # 404 is normal - user doesn't exist
                                farcaster_logger.error(
                                    f"Failed to parse data for seed user {username}: 404 - User not found"
                                )
                                continue  # Don't count as API failure
                            elif response.status >= 500:
                                # 5xx errors are API failures
                                farcaster_logger.error(
                                    f"Failed to parse data for seed user {username}: {response.status}, server error"
                                )
                                seed_user_api_failures += 1
                                continue

                        data = await response.json()
                        user = data.get("result", {}).get("user")
                        if user and "fid" in user:
                            seed_fids[username] = user["fid"]
                            all_users_to_track[username] = {
                                "fid": str(user["fid"]),
                                "followerCount": user.get("followerCount", 0),
                                "needs_fetch": True,
                            }
                    except Exception as e:
                        farcaster_logger.error(
                            f"Failed to parse data for seed user {username}: {e}"
                        )
                        seed_user_api_failures += 1

                # Check if any API failures occurred (1% threshold)
                failure_threshold = 0.01  # 1% failure rate
                if len(seed_usernames) > 0 and seed_user_api_failures > 0:
                    failure_rate = seed_user_api_failures / len(seed_usernames)
                    if failure_rate >= failure_threshold:
                        print(
                            f"{LogStyle.BOLD}{LogStyle.RED}❌ API failures detected ({seed_user_api_failures}/{len(seed_usernames)} = {failure_rate:.1%}). Farcaster API may be down. Aborting sync and will retry in 15 minutes.{LogStyle.ENDC}"
                        )
                        farcaster_logger.error(
                            f"Aborting sync cycle - {seed_user_api_failures}/{len(seed_usernames)} seed users had API failures"
                        )
                        # Don't update last_checked so we retry sooner
                        await asyncio.sleep(60)  # Wait 1 minute before next attempt
                        continue  # Skip to next cycle

                # Get all followings for all seed users concurrently
                following_tasks = []
                successful_following_fetches = 0

                for username, fid in seed_fids.items():
                    print(f"Getting followings for {username}...")
                    following_tasks.append(
                        get_all_followings_async(session, fid, username)
                    )

                all_followings_results = await asyncio.gather(
                    *following_tasks, return_exceptions=True
                )

                for (username, fid), following_list in zip(
                    seed_fids.items(), all_followings_results
                ):
                    if isinstance(following_list, Exception):
                        farcaster_logger.error(
                            f"Error fetching followings for {username}: {following_list}"
                        )
                        continue

                    if len(following_list) > 0:
                        successful_following_fetches += 1

                    for followed_user in following_list:
                        followed_username = followed_user.get("username")
                        if followed_username:
                            all_users_to_track[followed_username] = {
                                "fid": str(followed_user.get("fid", "")),
                                "followerCount": followed_user.get("followerCount", 0),
                                "needs_fetch": needs_wallet_update(followed_username),
                            }

                    print(f"✓ Found {len(following_list)} followings for {username}")

                # Check if we got enough successful following fetches
                if (
                    len(seed_fids) > 0
                    and successful_following_fetches < len(seed_fids) * 0.3
                ):  # Less than 30% success
                    print(
                        f"{LogStyle.BOLD}{LogStyle.RED}❌ Too few successful following fetches ({successful_following_fetches}/{len(seed_fids)}). Farcaster API may be down. Aborting sync.{LogStyle.ENDC}"
                    )
                    farcaster_logger.error(
                        f"Aborting sync cycle - only {successful_following_fetches}/{len(seed_fids)} seed users had successful following fetches"
                    )
                    await asyncio.sleep(60)  # Wait 1 minute before next attempt
                    continue  # Skip to next cycle

                # Only update last followings check if we had a successful sync
                last_checked["last_followings_check"] = datetime.now().isoformat()
                save_last_checked(last_checked)

                # Count removed users
                with data_lock:
                    previously_tracked = set(tracked_users_data.keys())
                    currently_tracked = set(all_users_to_track.keys())
                    removed_users = previously_tracked - currently_tracked
                    new_users = currently_tracked - previously_tracked

                # Safety check: Don't remove too many users at once
                if (
                    previously_tracked
                    and len(removed_users) / len(previously_tracked) > 0.5
                ):  # More than 50% removal
                    print(
                        f"{LogStyle.BOLD}{LogStyle.RED}⚠️ WARNING: Would remove {len(removed_users)}/{len(previously_tracked)} users (>50%). This looks like an API error. Aborting sync.{LogStyle.ENDC}"
                    )
                    farcaster_logger.error(
                        f"Aborting sync - would remove {len(removed_users)}/{len(previously_tracked)} users which is suspicious"
                    )
                    await asyncio.sleep(60)
                    continue

                if removed_users:
                    print(
                        f"⚠️  {len(removed_users)} users no longer followed by any seed user (will be removed)"
                    )
                    farcaster_logger.warning(
                        f"Removing {len(removed_users)} users no longer followed"
                    )

                if new_users:
                    print(f"✅ {len(new_users)} new users to track")
                    farcaster_logger.info(f"Found {len(new_users)} new users to track")

                print(
                    f"{LogStyle.GREEN}Phase 1 complete: Found {len(all_users_to_track)} total users to track{LogStyle.ENDC}"
                )

                # ==============================================
                # PHASE 2: Get wallet data for all users
                # ==============================================
                print(
                    f"\n{LogStyle.CYAN}Phase 2: Fetching wallet data...{LogStyle.ENDC}"
                )

                # Copy existing data for users that are still tracked
                with data_lock:
                    for username in all_users_to_track:
                        if username in tracked_users_data and not all_users_to_track[
                            username
                        ].get("needs_fetch", True):
                            # Preserve existing data for users that don't need updating
                            temp_tracked_users_data[username] = tracked_users_data[
                                username
                            ].copy()

                users_to_fetch = [
                    u
                    for u, info in all_users_to_track.items()
                    if info.get("needs_fetch", True)
                ]
                users_cached = len(all_users_to_track) - len(users_to_fetch)

                print(f"Need to fetch: {len(users_to_fetch)} users")
                print(f"Using cache: {users_cached} users")

                farcaster_logger.info(
                    f"Fetching wallet data for {len(users_to_fetch)} users"
                )

                # Fetch wallet data in batches concurrently
                failed_users = []
                api_failure_users = []  # Track only real API failures
                successful_fetches = 0
                batch_size = 50  # Process 50 users at a time

                for batch_start in range(0, len(users_to_fetch), batch_size):
                    # Check if test buy was completed
                    with test_buy_lock:
                        if test_buy_completed:
                            return

                    batch_end = min(batch_start + batch_size, len(users_to_fetch))
                    batch = users_to_fetch[batch_start:batch_end]

                    if (batch_start + 1) % 100 == 0:
                        print(
                            f"Processing batch... ({batch_start + 1}-{batch_end}/{len(users_to_fetch)})"
                        )

                    # Create tasks for this batch
                    tasks = []
                    for username in batch:
                        tasks.append(get_user_full_data_async(session, username))

                    # Execute batch concurrently
                    results = await asyncio.gather(*tasks, return_exceptions=True)

                    # Process results
                    for username, user_data in zip(batch, results):
                        if isinstance(user_data, Exception):
                            failed_users.append(username)
                            # Check if it's a 404 error (not an API failure)
                            if (
                                isinstance(user_data, aiohttp.ClientResponseError)
                                and user_data.status == 404
                            ):
                                # 404 is normal - user doesn't exist
                                farcaster_logger.error(
                                    f"Failed to fetch {username}: 404"
                                )
                            else:
                                # This is a real API failure
                                api_failure_users.append(username)
                                farcaster_logger.error(
                                    f"Failed to fetch {username}: {user_data}"
                                )
                        elif user_data:
                            temp_tracked_users_data[username] = {
                                "fid": user_data["fid"],
                                "followerCount": user_data["followerCount"],
                                "wallets": user_data["wallets"],
                                "lastWalletUpdate": datetime.now().isoformat(),
                            }
                            successful_fetches += 1
                        else:
                            failed_users.append(username)
                            # user_data is None - could be 404 or other normal failure

                    # Small delay between batches
                    await asyncio.sleep(0.1)

                if failed_users:
                    print(
                        f"{LogStyle.YELLOW}⚠️ Failed to fetch {len(failed_users)} users{LogStyle.ENDC}"
                    )
                    farcaster_logger.warning(
                        f"Failed to fetch {len(failed_users)} users: {', '.join(failed_users[:10])}{'...' if len(failed_users) > 10 else ''}"
                    )

                # Update last wallets check if we fetched any
                if users_to_fetch:
                    last_checked["last_wallets_check"] = datetime.now().isoformat()
                    save_last_checked(last_checked)

                # Update global data and save to file
                with data_lock:
                    tracked_users_data = temp_tracked_users_data
                    is_farcaster_synced = True

                # Save to file
                save_tracked_data(temp_tracked_users_data)

                # Calculate statistics
                total_wallets = sum(
                    len(user_data.get("wallets", []))
                    for user_data in temp_tracked_users_data.values()
                )
                users_needing_update = sum(
                    1
                    for username in temp_tracked_users_data
                    if needs_wallet_update(username)
                )

                # Print sync complete message
                print(f"\n{LogStyle.GREEN}✅ Farcaster accounts synced!{LogStyle.ENDC}")
                print(f"Total users: {len(tracked_users_data):,}")
                print(f"Total wallets: {total_wallets:,}")
                print(f"Fresh fetches: {successful_fetches:,} users")
                print(f"Failed fetches: {len(failed_users):,} users")
                print(f"Used cache: {users_cached:,} users")
                if removed_users:
                    print(f"Removed: {len(removed_users):,} users (no longer followed)")
                if new_users:
                    print(f"Added: {len(new_users):,} new users")
                print(f"Next wallet update needed: {users_needing_update:,} users")

                # Display buy RPC status
                with buy_rpc_lock:
                    if CONFIG.get("blockchain", {}).get("buy_rpc_url"):
                        if buy_rpc_status["is_healthy"]:
                            print(
                                f"\n{LogStyle.GREEN}✅ Buy RPC is healthy{LogStyle.ENDC}"
                            )
                        else:
                            print(
                                f"\n{LogStyle.BOLD}{LogStyle.RED}🚨 BUY RPC IS DOWN! Autobuy will fail!{LogStyle.ENDC}"
                            )
                if monitoring_mode_active:
                    print(
                        f"\n{LogStyle.YELLOW}📊 MONITORING MODE - Autobuy DISABLED{LogStyle.ENDC}"
                    )
                # Display autobuy status or test mode
                elif test_mode_active:
                    test_config = get_test_mode_config()
                    print(f"\n{LogStyle.YELLOW}🧪 TEST MODE ACTIVE{LogStyle.ENDC}")
                    print(f"   Will buy next {test_config['interface_to_test']} token")
                    print(f"   Amount: {test_config['buy_amount_eth']} ETH")
                    print(f"   Gas: {test_config['gas_gwei']} gwei")
                    print(f"   Then exit script")
                else:
                    autobuy_config = get_autobuy_config()
                    if PRIVATE_KEY and autobuy_config["enabled"]:
                        print(f"\n{LogStyle.CYAN}🎯 AUTOBUY ENABLED{LogStyle.ENDC}")
                        print(f"   Min followers: {autobuy_config['min_followers']}")
                        print(
                            f"   Default amount: {autobuy_config['default_buy_amount_eth']} ETH"
                        )
                        print(
                            f"   High follower amount (500+): {autobuy_config['high_follower_buy_amount_eth']} ETH"
                        )
                        print(
                            f"   Gas: {autobuy_config['default_gas_gwei']}-{autobuy_config['max_gas_gwei']} gwei"
                        )
                        print(
                            f"   10K+ followers: {autobuy_config.get('mega_follower_gas_gwei', 750)} gwei, up to {autobuy_config.get('mega_follower_max_previous_tokens', 2)} previous tokens"
                        )

                        # Display blacklisted users if any
                        blacklisted_users = get_blacklisted_usernames()
                        if blacklisted_users:
                            print(
                                f"\n{LogStyle.RED}🚫 BLACKLISTED USERS:{LogStyle.ENDC}"
                            )
                            for user in blacklisted_users:
                                print(f"   • @{user}")
                    else:
                        if not PRIVATE_KEY:
                            print(
                                f"\n{LogStyle.YELLOW}⚠️ AUTOBUY DISABLED - No private key loaded{LogStyle.ENDC}"
                            )
                        else:
                            print(
                                f"\n{LogStyle.YELLOW}⚠️ AUTOBUY DISABLED in config{LogStyle.ENDC}"
                            )

                # Log summary
                farcaster_logger.info(
                    f"Sync complete - Total: {len(tracked_users_data)}, "
                    f"Fetched: {successful_fetches}, Failed: {len(failed_users)}, "
                    f"Cached: {users_cached}, New: {len(new_users)}, Removed: {len(removed_users)}"
                )

            except Exception as e:
                farcaster_logger.error(
                    f"Critical error in Farcaster tracking cycle: {e}", exc_info=True
                )
                print(
                    f"{LogStyle.RED}Critical error in Farcaster sync: {e}{LogStyle.ENDC}"
                )
                await asyncio.sleep(60)  # Wait before retrying


def run_farcaster_tracking_cycle():
    """Wrapper to run async Farcaster tracking in sync context"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(run_farcaster_tracking_cycle_async())
    finally:
        loop.close()


# ==============================================================================
# --- BLOCKCHAIN TOKEN MONITOR FUNCTIONS ---
# ==============================================================================


def extract_context_from_tx_input(w3, tx_hash) -> Optional[dict]:
    """Extract context (containing FID and interface) from the transaction input data."""
    try:
        # Get the transaction
        tx = w3.eth.get_transaction(tx_hash)

        # Get V3 factory address from new config structure
        factories = CONFIG.get("blockchain", {}).get("factories", {})
        v3_factory = factories.get("v3", {})
        factory_address = v3_factory.get("address")

        if not factory_address:
            blockchain_logger.error("No V3 factory address found in configuration")
            return None

        # Create contract instance to decode input
        factory_contract = w3.eth.contract(
            address=Web3.to_checksum_address(factory_address),
            abi=FACTORY_ABI,
        )

        # Decode the input data
        try:
            decoded_input = factory_contract.decode_function_input(tx.input)
            function_name = decoded_input[0].fn_name

            # Check if it's a deployToken function
            if function_name in [
                "deployToken",
                "deployTokenWithCustomTeamRewardRecipient",
            ]:
                # Get the deployment config
                deployment_config = decoded_input[1].get("deploymentConfig")
                if deployment_config:
                    token_config = deployment_config.get("tokenConfig")
                    if token_config:
                        context_str = token_config.get("context", "")
                        if context_str:
                            # Parse the context JSON
                            context_data = json.loads(context_str)
                            return context_data

        except Exception as e:
            blockchain_logger.debug(f"Failed to decode tx input: {e}")

    except Exception as e:
        blockchain_logger.error(f"Error extracting context from tx: {e}")

    return None


def is_interface_blacklisted(interface: str) -> bool:
    """Check if an interface is blacklisted."""
    # In test mode, the test interface is not blacklisted
    if test_mode_active:
        test_config = get_test_mode_config()
        if interface == test_config.get("interface_to_test", "Bankr"):
            return False

    return interface in CONFIG.get("blacklisted_interfaces", [])


def check_if_tracked_by_wallet(creator_address: str) -> Optional[Tuple[str, dict]]:
    """Check if a wallet address belongs to a tracked user. Returns (username, user_data) or None."""
    creator_lower = creator_address.lower()

    with data_lock:
        for username, user_data in tracked_users_data.items():
            wallets = user_data.get("wallets", [])
            if creator_lower in [w.lower() for w in wallets]:
                return (username, user_data)

    return None


def safe_print_unicode(text: str):
    """Safely print Unicode text, falling back to ASCII if needed."""
    try:
        print(text)
    except UnicodeEncodeError:
        # Fallback: encode to ASCII with replacement
        safe_text = text.encode("ascii", "replace").decode("ascii")
        print(safe_text)


async def process_token_launch_async(event_log, w3, protocol_version="v3"):
    """Async version of process_token_launch with protocol support"""
    # Select appropriate ABI based on protocol
    if protocol_version == "v4":
        factory_contract = w3.eth.contract(abi=V4_TOKEN_CREATED_ABI)
    else:
        factory_contract = w3.eth.contract(abi=TOKEN_CREATED_ABI)

    try:
        decoded_log = factory_contract.events.TokenCreated().process_log(event_log)
        args = decoded_log["args"]

        # Extract basic info based on protocol version
        if protocol_version == "v4":
            name = args.get("tokenName", "N/A")
            symbol = args.get("tokenSymbol", "N/A")
            token_address = args.get("tokenAddress", "N/A")
            metadata_str = args.get("tokenMetadata", "{}")
        else:
            name = args.get("name", "N/A")
            symbol = args.get("symbol", "N/A")
            token_address = args.get("tokenAddress", "N/A")
            metadata_str = args.get("metadata", "{}")

        # Extract V4-specific data
        pool_data = None
        if protocol_version == "v4":
            # Get the transaction hash to fetch the full transaction receipt
            tx_hash = event_log.get("transactionHash")

            # Default pool data from event
            pool_data = {
                "protocol": "uniswap_v4",
                "pool_hook": args.get("poolHook"),
                "pool_id": args.get("poolId"),
                "paired_token": args.get("pairedToken"),
                "locker": args.get("locker"),
                "mev_module": args.get("mevModule"),
                "starting_tick": args.get("startingTick"),
                "tick_spacing": 200,  # Default
                "fee": 8388608,  # Default - will be overridden from API
            }

        # Get the transaction hash from the event
        tx_hash = event_log.get("transactionHash")

        # Initialize variables
        creator_address = None
        context = None
        fid = None
        interface = None

        # Get the actual creator from the transaction
        if tx_hash:
            try:
                # Get the transaction to extract the sender (run in executor)
                tx = await asyncio.get_event_loop().run_in_executor(
                    executor, w3.eth.get_transaction, tx_hash
                )
                creator_address = tx[
                    "from"
                ]  # The actual wallet that sent the transaction

                # Extract context (FID and interface)
                if protocol_version == "v4":
                    # V4 has context in the event directly
                    context_str = args.get("tokenContext", "{}")
                    if context_str:
                        try:
                            context = json.loads(context_str)
                            fid = context.get("id")
                            interface = context.get("interface")
                        except:
                            pass
                else:
                    # V3 needs to extract from transaction input
                    context = await asyncio.get_event_loop().run_in_executor(
                        executor, extract_context_from_tx_input, w3, tx_hash
                    )
                    if context:
                        fid = context.get("id")
                        interface = context.get("interface")

            except Exception as e:
                blockchain_logger.error(
                    f"Error getting transaction details for {tx_hash}: {e}"
                )
                # Fall back to event data if we can't get the transaction
                if protocol_version == "v4":
                    creator_address = args.get("msgSender", "N/A")
                else:
                    creator_address = args.get("creatorAdmin", "N/A")
        else:
            # Fall back to event data if no tx hash
            if protocol_version == "v4":
                creator_address = args.get("msgSender", "N/A")
            else:
                creator_address = args.get("creatorAdmin", "N/A")
            blockchain_logger.warning("No transaction hash in event log")

        if fid:
            fid = str(fid).strip()
            if fid.lower() == "undefined" or not fid.isdigit():
                fid = None
        else:
            fid = None  # Explicitly set to None if empty

        # Check Bankr mode FIRST before any other checks
        bankr_config = get_bankr_mode_config()
        if bankr_config["enabled"] and interface == "Bankr":
            # Check ticker filter if specified
            if bankr_config["ticker_filter"]:
                # If ticker filter is set, only proceed if symbol matches
                if symbol != bankr_config["ticker_filter"]:
                    safe_print_unicode(
                        f"{LogStyle.CYAN}Bankr mode: Skipping {symbol} (looking for ticker: {bankr_config['ticker_filter']}){LogStyle.ENDC}"
                    )
                    blockchain_logger.info(
                        f"BANKR MODE SKIP - Token {symbol} doesn't match ticker filter: {bankr_config['ticker_filter']}"
                    )
                    return

            # Log Bankr mode detection
            safe_print_unicode(
                f"{LogStyle.BOLD}{LogStyle.YELLOW}💎 BANKR MODE: Found Bankr token: {symbol} ({protocol_version.upper()}){LogStyle.ENDC}"
            )
            blockchain_logger.info(
                f"BANKR MODE TRIGGERED - Token {symbol} at {token_address}, Interface: Bankr"
            )

            # Display token info (minimal for Bankr mode)
            current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            safe_print_unicode("\n" + LogStyle.HEADER + "=" * 80 + LogStyle.ENDC)
            safe_print_unicode(
                f"{LogStyle.BOLD}{LogStyle.YELLOW}[{current_time}] 💎 BANKR MODE TOKEN: ${symbol}{LogStyle.ENDC}"
            )
            safe_print_unicode(LogStyle.HEADER + "-" * 80 + LogStyle.ENDC)
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Token CA:':<13}{LogStyle.ENDC}{LogStyle.YELLOW}{token_address}{LogStyle.ENDC}"
            )
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Protocol:':<13}{LogStyle.ENDC}{protocol_version.upper()}"
            )
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Buy Params:':<13}{LogStyle.ENDC}{LogStyle.BOLD}{bankr_config['buy_amount_eth']} ETH @ {bankr_config['gas_gwei']} gwei (BANKR MODE){LogStyle.ENDC}"
            )
            safe_print_unicode(LogStyle.HEADER + "=" * 80 + LogStyle.ENDC)

            # Execute Bankr mode buy immediately
            # Use dummy values for username/fid as they don't matter for Bankr mode
            await execute_autobuy(
                token_address=token_address,
                token_symbol=symbol,
                follower_count=1,  # Dummy value
                username="bankr_mode",
                fid="bankr_mode",
                is_test_buy=False,
                protocol_version=protocol_version,
                pool_data=pool_data,
            )
            return  # Exit early, no need for further processing

        # Check if this is a test token
        is_test = is_test_token(name, symbol)

        # Check if this is a special wallet
        is_special = is_special_wallet(creator_address)
        special_config = (
            get_special_wallet_config(creator_address) if is_special else None
        )

        # Get follower count early for determining ultra follower status
        follower_count = 0
        farcaster_username = None
        wallet_count = 0
        tracked_by_wallet = False
        tracked_user_data = None

        # First check by FID (only if we have a valid FID)
        if fid and fid != "Unknown" and fid.lower() != "undefined":
            with data_lock:
                for username, user_data in tracked_users_data.items():
                    user_fid = user_data.get("fid")
                    if user_fid and user_fid == fid:
                        farcaster_username = f"@{username}"
                        wallet_count = len(user_data.get("wallets", []))
                        follower_count = user_data.get("followerCount", 0)
                        tracked_user_data = user_data
                        break
        else:
            # Log that we have no FID to check
            blockchain_logger.debug(
                f"No valid FID for token {symbol}, will check by wallet only"
            )

        # If not found by FID and not a special wallet, check by wallet
        if not farcaster_username and not is_special:
            wallet_result = check_if_tracked_by_wallet(creator_address)
            if wallet_result:
                username, user_data = wallet_result
                farcaster_username = f"@{username}"
                wallet_count = len(user_data.get("wallets", []))
                follower_count = user_data.get("followerCount", 0)
                tracked_by_wallet = True
                tracked_user_data = user_data
                # Update the FID if we found it from wallet lookup
                if not fid:
                    fid = user_data.get("fid", "Unknown")

        # Check if username is blacklisted - this happens BEFORE any other checks
        if farcaster_username and is_username_blacklisted(farcaster_username):
            safe_print_unicode(
                f"{LogStyle.RED}❌ Token {symbol} from blacklisted user {farcaster_username} ({follower_count:,} followers) - SKIPPING{LogStyle.ENDC}"
            )
            blockchain_logger.info(
                f"BLACKLISTED USER - Token {symbol} by {farcaster_username} (FID: {fid}, Followers: {follower_count}) - User is blacklisted"
            )
            return

        # Get autobuy config to check follower thresholds
        autobuy_config = get_autobuy_config()
        mega_follower_threshold = autobuy_config.get("mega_follower_threshold", 10000)
        ultra_follower_threshold = autobuy_config.get("ultra_follower_threshold", 50000)
        is_mega_follower = follower_count >= mega_follower_threshold
        is_ultra_follower = follower_count >= ultra_follower_threshold

        # Log token detection with special wallet and follower tier info
        test_flag = " (TEST TOKEN)" if is_test else ""
        special_flag = f" (SPECIAL: {special_config['name']})" if is_special else ""
        follower_flag = ""
        if is_ultra_follower:
            follower_flag = " (50K+ FOLLOWER)"
        elif is_mega_follower:
            follower_flag = " (10K+ FOLLOWER)"
        protocol_flag = f" [{protocol_version.upper()}]"

        # Log pool data for V4
        pool_info = ""
        if protocol_version == "v4" and pool_data:
            pool_info = f", Fee: {pool_data.get('fee', 'Unknown')}, TickSpacing: {pool_data.get('tick_spacing', 'Unknown')}"

        blockchain_logger.info(
            f"Token detected{protocol_flag}: {symbol} at {token_address}, "
            f"FID: {fid if fid else 'None'}, Interface: {interface}, "
            f"Creator: {creator_address}, Followers: {follower_count}{test_flag}{special_flag}{follower_flag}{pool_info}"
        )

        # Special handling for test tokens from ultra followers
        if is_ultra_follower and is_test:
            safe_print_unicode(
                f"{LogStyle.BOLD}{LogStyle.CYAN}🌟 Test token by 50K+ follower detected - will be counted and bought!{LogStyle.ENDC}"
            )

        # In test mode, check if this is the interface we're looking for
        if test_mode_active:
            test_config = get_test_mode_config()
            target_interface = test_config.get("interface_to_test", "Bankr")

            if interface == target_interface:
                safe_print_unicode(
                    f"{LogStyle.YELLOW}🧪 TEST MODE: Found {target_interface} token: {symbol} ({protocol_version.upper()}){LogStyle.ENDC}"
                )

                # Execute test buy immediately
                await execute_autobuy(
                    token_address=token_address,
                    token_symbol=symbol,
                    follower_count=1,  # Dummy value for test
                    username="test_user",
                    fid=fid or "test_fid",
                    is_test_buy=True,
                    protocol_version=protocol_version,
                    pool_data=pool_data,
                )
                return
            else:
                safe_print_unicode(
                    f"{LogStyle.CYAN}Test mode: Skipping {symbol} (interface: {interface}, looking for: {target_interface}){LogStyle.ENDC}"
                )
                return

        # Check if interface is blacklisted (normal mode)
        if interface and is_interface_blacklisted(interface):
            safe_print_unicode(
                f"{LogStyle.YELLOW}⚠️ Token {symbol} from blacklisted interface '{interface}' (skipping){LogStyle.ENDC}"
            )
            blockchain_logger.info(
                f"SKIPPED - Token {symbol} by wallet {creator_address} (FID: {fid}) - Reason: Blacklisted interface '{interface}'"
            )
            return

        # If not tracked at all
        if not farcaster_username:
            # Still need to update seen counts for untracked users
            if not is_test or (
                is_ultra_follower
                and autobuy_config.get("ultra_follower_count_test_tokens", True)
            ):
                check_and_update_seen(
                    fid, creator_address, is_test, is_special, follower_count
                )
            not_tracked_reason = (
                "FID not in tracked users"
                if is_special
                else "Creator not in tracked users"
            )
            blockchain_logger.info(
                f"NOT TRACKED - Token {symbol} by wallet {creator_address} (FID: {fid}) - Reason: {not_tracked_reason}"
            )
            return

        # Check if this FID/wallet should be skipped based on previous token count
        should_skip_fid, should_skip_wallet, counts = check_and_update_seen(
            fid, creator_address, is_test, is_special, follower_count
        )

        # Determine if we should skip
        # For 50k+ followers with test tokens, never skip if unlimited is enabled
        if is_ultra_follower and autobuy_config.get(
            "ultra_follower_unlimited_tokens", True
        ):
            should_skip = False
        else:
            should_skip = should_skip_fid or should_skip_wallet

        # Build detailed message about why we might skip
        if (
            should_skip
            and not is_test
            and not (
                is_ultra_follower
                and autobuy_config.get("ultra_follower_unlimited_tokens", True)
            )
        ):
            # Build detailed skip reasons
            skip_reasons = []
            if should_skip_fid:
                if is_ultra_follower:
                    skip_reasons.append(f"FID {fid} token limit reached")
                elif is_mega_follower:
                    skip_reasons.append(
                        f"FID {fid} already has {counts['fid_previous']} token(s) (10k+ follower limit: {autobuy_config.get('mega_follower_max_previous_tokens', 2)})"
                    )
                else:
                    skip_reasons.append(
                        f"FID {fid} already has {counts['fid_previous']} token(s)"
                    )

            if should_skip_wallet and not is_special:
                if is_ultra_follower:
                    skip_reasons.append(f"Wallet {creator_address} token limit reached")
                elif is_mega_follower:
                    skip_reasons.append(
                        f"Wallet {creator_address} already has {counts['wallet_previous']} token(s) (10k+ follower limit: {autobuy_config.get('mega_follower_max_previous_tokens', 2)})"
                    )
                else:
                    skip_reasons.append(
                        f"Wallet {creator_address} already has {counts['wallet_previous']} token(s)"
                    )

            skip_reason_str = " AND ".join(skip_reasons)

            safe_print_unicode(
                f"{LogStyle.YELLOW}⚠️ Skipping token {symbol} by {farcaster_username} ({follower_count:,} followers) - {skip_reason_str}{LogStyle.ENDC}"
            )
            blockchain_logger.info(
                f"SKIPPED - Token {symbol} by {farcaster_username} (FID: {fid}, Wallet: {creator_address}, Followers: {follower_count}) - Reason: {skip_reason_str}"
            )
            return

        # If we got here, show the token
        current_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        # Try to parse the metadata for description and socials
        description = ""
        socials_from_meta = {}
        try:
            parsed = json.loads(metadata_str)
            description = parsed.get("description", "").strip().replace("\n", " ")
            for social in parsed.get("socialMediaUrls", []):
                platform = social.get("platform", "link").capitalize()
                url = social.get("url", "")
                if platform and url:
                    socials_from_meta[platform] = url
        except:
            pass

        # Display the token launch
        if is_test:
            if is_ultra_follower:
                header = f"🌟🌟 TEST TOKEN (50K+ FOLLOWER) {protocol_flag}: ${symbol}"
                blockchain_logger.info(
                    f"TEST TOKEN BY ULTRA FOLLOWER - Token {symbol} by {farcaster_username} (FID: {fid}, Wallet: {creator_address}, Followers: {follower_count}) - Test token counted and will be bought"
                )
            else:
                header = f"🧪 TEST TOKEN {protocol_flag}: ${symbol}"
                blockchain_logger.info(
                    f"TEST TOKEN SHOWN - Token {symbol} by {farcaster_username} (FID: {fid}, Wallet: {creator_address}) - Test tokens don't count towards limits"
                )
        else:
            token_num = counts["fid_count"]
            if is_ultra_follower:
                header = f"🌟🌟 NEW TOKEN LAUNCH {protocol_flag}: ${symbol} (TOKEN #{token_num} - 50K+ FOLLOWER - UNLIMITED)"
            elif is_mega_follower and token_num > 1:
                header = f"🌟 NEW TOKEN LAUNCH {protocol_flag}: ${symbol} (TOKEN #{token_num} - 10K+ FOLLOWER)"
            else:
                header = f"🚀 NEW TOKEN LAUNCH {protocol_flag}: ${symbol} (FIRST TOKEN)"
            blockchain_logger.info(
                f"TOKEN SHOWN - Token #{token_num} by {farcaster_username} (FID: {fid}, Wallet: {creator_address}, Followers: {follower_count}) - Token: {symbol} at {token_address}"
            )

        safe_print_unicode("\n" + LogStyle.HEADER + "=" * 80 + LogStyle.ENDC)
        safe_print_unicode(
            f"{LogStyle.BOLD}{LogStyle.GREEN if not is_test else (LogStyle.CYAN if is_ultra_follower else LogStyle.YELLOW)}[{current_time}] {header}{LogStyle.ENDC}"
        )
        safe_print_unicode(LogStyle.HEADER + "-" * 80 + LogStyle.ENDC)
        safe_print_unicode(
            f"  {LogStyle.CYAN}{'Name:':<13}{LogStyle.ENDC}{LogStyle.BOLD}{name}{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"  {LogStyle.CYAN}{'Token CA:':<13}{LogStyle.ENDC}{LogStyle.YELLOW}{token_address}{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"  {LogStyle.CYAN}{'Creator Addr:':<13}{LogStyle.ENDC}{LogStyle.YELLOW}{creator_address}{LogStyle.ENDC}"
        )

        tracking_method = " (tracked by wallet)" if tracked_by_wallet else ""
        if is_special:
            tracking_method = f" ({special_config['name']})"

        # Add follower tier indicator
        follower_indicator = ""
        if is_ultra_follower:
            follower_indicator = " 🌟🌟"
        elif is_mega_follower:
            follower_indicator = " 🌟"

        safe_print_unicode(
            f"  {LogStyle.CYAN}{'Farcaster:':<13}{LogStyle.ENDC}"
            f"{farcaster_username if farcaster_username else 'Not tracked'} "
            f"(FID: {fid if fid else 'None'}, {follower_count:,} followers{follower_indicator}, "
            f"{wallet_count} wallets){tracking_method}"
        )

        if interface:
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Interface:':<13}{LogStyle.ENDC}{interface}"
            )

        # Show protocol version
        safe_print_unicode(
            f"  {LogStyle.CYAN}{'Protocol:':<13}{LogStyle.ENDC}{protocol_version.upper()}"
        )

        # Show V4-specific pool data if available
        if protocol_version == "v4" and pool_data:
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Paired Token:':<13}{LogStyle.ENDC}{pool_data.get('paired_token', 'N/A')}"
            )
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Pool Hook:':<13}{LogStyle.ENDC}{pool_data.get('pool_hook', 'N/A')}"
            )
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Pool Fee:':<13}{LogStyle.ENDC}{pool_data.get('fee', 'N/A')}"
            )
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Tick Spacing:':<13}{LogStyle.ENDC}{pool_data.get('tick_spacing', 'N/A')}"
            )

        # Show status for test tokens
        if is_test:
            if is_ultra_follower:
                safe_print_unicode(
                    f"  {LogStyle.CYAN}{'Status:':<13}TEST TOKEN - Counted for 50K+ follower{LogStyle.ENDC}"
                )
            else:
                safe_print_unicode(
                    f"  {LogStyle.YELLOW}{'Status:':<13}TEST TOKEN - Not counted{LogStyle.ENDC}"
                )

        # Show token counts
        count_info = []
        if fid and fid != "Unknown":
            count_info.append(f"FID tokens: {counts['fid_count']}")
        if not is_special:  # Only show wallet count for non-special wallets
            count_info.append(f"Wallet tokens: {counts['wallet_count']}")
        safe_print_unicode(
            f"  {LogStyle.CYAN}{'Token Count:':<13}{LogStyle.ENDC}{', '.join(count_info)}"
        )

        # Show buy parameters
        if is_ultra_follower:
            buy_amount = autobuy_config.get("ultra_follower_buy_amount_eth", 5.0)
            gas_price = autobuy_config.get("ultra_follower_gas_gwei", 1000)
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Buy Params:':<13}{LogStyle.ENDC}{LogStyle.BOLD}{buy_amount} ETH @ {gas_price} gwei (50K+ TIER){LogStyle.ENDC}"
            )
        elif is_mega_follower:
            buy_amount = autobuy_config.get("mega_follower_buy_amount_eth", 3.0)
            gas_price = autobuy_config.get("mega_follower_gas_gwei", 750)
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Buy Params:':<13}{LogStyle.ENDC}{LogStyle.BOLD}{buy_amount} ETH @ {gas_price} gwei (10K+ TIER){LogStyle.ENDC}"
            )
        else:
            buy_amount = calculate_buy_amount(follower_count)
            gas_price = calculate_gas_price(follower_count)
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Buy Params:':<13}{LogStyle.ENDC}{buy_amount} ETH @ {gas_price} gwei"
            )

        if description:
            safe_print_unicode(
                f"  {LogStyle.CYAN}{'Description:':<13}{LogStyle.ENDC}{description[:200]}{'...' if len(description) > 200 else ''}"
            )
        if socials_from_meta:
            safe_print_unicode(f"  {LogStyle.CYAN}{'Socials:':<13}{LogStyle.ENDC}")
            for platform, url in socials_from_meta.items():
                safe_print_unicode(
                    f"    {LogStyle.BLUE}• {platform}:{LogStyle.ENDC} {url}"
                )
        safe_print_unicode(LogStyle.HEADER + "=" * 80 + LogStyle.ENDC)

        # Execute autobuy if conditions are met
        # Buy if: not in monitoring mode AND not in test mode AND (not a test token OR is ultra follower) AND not skipped AND has followers
        if (
            not monitoring_mode_active
            and not test_mode_active
            and (
                not is_test
                or (
                    is_ultra_follower
                    and autobuy_config.get("ultra_follower_count_test_tokens", True)
                )
            )
            and not should_skip
            and follower_count > 0
        ):
            # Execute autobuy
            username_clean = farcaster_username.replace("@", "")
            await execute_autobuy(
                token_address=token_address,
                token_symbol=symbol,
                follower_count=follower_count,
                username=username_clean,
                fid=fid,
                is_test_buy=False,
                protocol_version=protocol_version,
                pool_data=pool_data,
            )
        elif (
            monitoring_mode_active
            and not test_mode_active
            and not should_skip
            and follower_count > 0
        ):
            # Log that we would have bought in monitoring mode
            safe_print_unicode(
                f"{LogStyle.YELLOW}📊 MONITORING MODE: Would have bought {symbol} ({calculate_buy_amount(follower_count)} ETH @ {calculate_gas_price(follower_count)} gwei){LogStyle.ENDC}"
            )
            autobuy_logger.info(
                f"MONITORING MODE: Would have bought {symbol} by {farcaster_username} ({follower_count} followers) - {calculate_buy_amount(follower_count)} ETH @ {calculate_gas_price(follower_count)} gwei"
            )

    except (exceptions.MismatchedABI, Exception) as e:
        blockchain_logger.error(
            f"Error processing {protocol_version} token launch: {e}", exc_info=True
        )
        safe_print_unicode(
            f"{LogStyle.RED}Error processing {protocol_version} log: {e}{LogStyle.ENDC}"
        )


def process_token_launch(event_log, w3):
    """Sync wrapper for async process_token_launch"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(process_token_launch_async(event_log, w3))
    finally:
        loop.close()


async def get_logs_with_retry(w3, event_filter, max_retries=5):
    """Get logs with retry logic"""
    for attempt in range(max_retries):
        try:
            loop = asyncio.get_event_loop()
            return await loop.run_in_executor(None, w3.eth.get_logs, event_filter)
        except Exception as e:
            if attempt == max_retries - 1:
                raise
            wait_time = min(2**attempt, 30)
            blockchain_logger.warning(f"RPC error, retrying in {wait_time}s: {e}")
            await asyncio.sleep(wait_time)


async def monitor_new_tokens_async():
    """Async version of monitor_new_tokens with unified block processing for both V3 and V4"""
    safe_print_unicode(
        f"{LogStyle.BLUE}Attempting to connect to RPC: {CONFIG['blockchain']['rpc_url']}{LogStyle.ENDC}"
    )
    blockchain_logger.info(f"Connecting to RPC: {CONFIG['blockchain']['rpc_url']}")

    # Create Web3 instance with connection pooling
    session = requests.Session()
    session.mount(
        "http://", requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10)
    )
    session.mount(
        "https://", requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10)
    )

    w3 = Web3(HTTPProvider(CONFIG["blockchain"]["rpc_url"], session=session))

    if not w3.is_connected():
        safe_print_unicode(
            f"{LogStyle.RED}❌ Failed to connect to RPC. Exiting.{LogStyle.ENDC}"
        )
        blockchain_logger.error("Failed to connect to RPC")
        return

    safe_print_unicode(
        f"{LogStyle.GREEN}✅ RPC Connected. Current Block: {w3.eth.block_number}{LogStyle.ENDC}"
    )
    blockchain_logger.info(f"RPC connected. Current block: {w3.eth.block_number}")

    # Get factory configurations
    factories = CONFIG.get("blockchain", {}).get("factories", {})
    if not factories:
        # Fallback to old configuration format for backward compatibility
        old_factory_address = CONFIG.get("blockchain", {}).get(
            "factory_contract_address"
        )
        old_event_signature = CONFIG.get("blockchain", {}).get(
            "token_created_event_signature"
        )

        if old_factory_address and old_event_signature:
            factories = {
                "v3": {
                    "address": old_factory_address,
                    "event_signature": old_event_signature,
                }
            }
        else:
            safe_print_unicode(
                f"{LogStyle.RED}❌ No factory configuration found. Please update config.json{LogStyle.ENDC}"
            )
            return

    # Display factory configuration
    safe_print_unicode(f"{LogStyle.CYAN}Monitoring token factories:{LogStyle.ENDC}")
    for version, factory_config in factories.items():
        safe_print_unicode(f"  • {version.upper()}: {factory_config['address']}")

    # Display configuration messages
    buy_rpc_url = CONFIG.get("blockchain", {}).get("buy_rpc_url")
    if buy_rpc_url:
        safe_print_unicode(
            f"{LogStyle.CYAN}Buy RPC configured: {buy_rpc_url}{LogStyle.ENDC}"
        )
    else:
        safe_print_unicode(
            f"{LogStyle.YELLOW}⚠️ No buy RPC configured, using monitoring RPC for buys{LogStyle.ENDC}"
        )

    # Display special wallets
    special_wallets = get_special_wallets()
    if special_wallets:
        safe_print_unicode(
            f"{LogStyle.CYAN}Special wallets (FID-only checking):{LogStyle.ENDC}"
        )
        for addr, config in special_wallets.items():
            safe_print_unicode(f"  • {addr}: {config['name']}")

    # Display test mode or blacklisted interfaces
    if test_mode_active:
        test_config = get_test_mode_config()
        safe_print_unicode(
            f"{LogStyle.YELLOW}🧪 TEST MODE: Looking for {test_config['interface_to_test']} tokens{LogStyle.ENDC}"
        )
    # Display monitoring mode warning
    if monitoring_mode_active:
        safe_print_unicode(f"\n{LogStyle.YELLOW}{'='*60}{LogStyle.ENDC}")
        safe_print_unicode(
            f"{LogStyle.BOLD}{LogStyle.YELLOW}📊 MONITORING MODE ACTIVE 📊{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"{LogStyle.YELLOW}Will monitor and track tokens but NOT execute any buys{LogStyle.ENDC}"
        )
        safe_print_unicode(f"{LogStyle.YELLOW}{'='*60}{LogStyle.ENDC}\n")
    else:
        if CONFIG.get("blacklisted_interfaces"):
            safe_print_unicode(
                f"{LogStyle.CYAN}Blacklisted interfaces: {', '.join(CONFIG['blacklisted_interfaces'])}{LogStyle.ENDC}"
            )

        # Display blacklisted usernames
        blacklisted_usernames = get_blacklisted_usernames()
        if blacklisted_usernames:
            safe_print_unicode(
                f"{LogStyle.CYAN}Blacklisted users: @{', @'.join(blacklisted_usernames)}{LogStyle.ENDC}"
            )

    # Display test token keywords
    test_keywords = CONFIG.get(
        "test_token_keywords",
        ["test", "tst", "testing", "test_", "test-", "_test", "-test"],
    )
    safe_print_unicode(
        f"{LogStyle.CYAN}Test token keywords: {', '.join(test_keywords)}{LogStyle.ENDC}"
    )

    # ALWAYS START FROM THE LATEST BLOCK - NO PERSISTENT STATE!
    last_checked_block = w3.eth.block_number - 1
    safe_print_unicode(
        f"{LogStyle.CYAN}Starting from block {last_checked_block} (latest - 1){LogStyle.ENDC}"
    )
    blockchain_logger.info(f"Starting from block {last_checked_block} (latest - 1)")

    # Determine monitoring message
    monitoring_protocols = " & ".join([v.upper() for v in factories.keys()])
    if is_farcaster_synced:
        safe_print_unicode(
            f"\n{LogStyle.CYAN}🔎 Monitoring for new token launches ({monitoring_protocols})...{LogStyle.ENDC}"
        )
    else:
        safe_print_unicode(
            f"\n{LogStyle.CYAN}🔎 Monitoring for new token launches ({monitoring_protocols})... (Waiting for initial Farcaster sync){LogStyle.ENDC}"
        )

    consecutive_errors = 0

    while True:
        try:
            # Check if test buy was completed
            with test_buy_lock:
                if test_buy_completed:
                    break

            # Get current block
            current_block = await asyncio.get_event_loop().run_in_executor(
                None, lambda: w3.eth.block_number
            )

            # If we're caught up, wait for new blocks
            if last_checked_block >= current_block:
                await asyncio.sleep(
                    CONFIG["blockchain"]["poll_interval"]
                )  # Use configured poll interval
                continue

            # Process any unprocessed blocks
            while last_checked_block < current_block:
                # Process in chunks to avoid overwhelming the RPC
                chunk_size = min(100, current_block - last_checked_block)
                to_block = last_checked_block + chunk_size

                try:
                    # Get logs for all factories
                    all_logs = []

                    for version, factory_config in factories.items():
                        # Create event filter for this factory
                        event_filter = {
                            "fromBlock": last_checked_block + 1,
                            "toBlock": to_block,
                            "address": Web3.to_checksum_address(
                                factory_config["address"]
                            ),
                            "topics": [factory_config["event_signature"]],
                        }

                        # Get logs
                        logs = await get_logs_with_retry(w3, event_filter)

                        # Add protocol version to each log
                        for log in logs:
                            # Convert AttributeDict to regular dict
                            log_dict = dict(log)
                            log_dict["protocol_version"] = version
                            all_logs.append(log_dict)

                    if all_logs:
                        blockchain_logger.info(
                            f"Found {len(all_logs)} token creation events in blocks {last_checked_block + 1}-{to_block}"
                        )

                        # Sort logs by block number and transaction index for chronological order
                        all_logs.sort(
                            key=lambda x: (x["blockNumber"], x["transactionIndex"])
                        )

                        # Process events
                        for event_log in all_logs:
                            protocol_version = event_log.get("protocol_version", "v3")
                            await process_token_launch_async(
                                event_log, w3, protocol_version
                            )

                    # Update last checked block
                    last_checked_block = to_block
                    consecutive_errors = 0  # Reset error counter on success

                except Exception as e:
                    consecutive_errors += 1
                    safe_print_unicode(
                        f"\n{LogStyle.RED}Error fetching blocks {last_checked_block + 1} to {to_block}: {e}{LogStyle.ENDC}"
                    )
                    blockchain_logger.error(
                        f"Error fetching blocks {last_checked_block + 1}-{to_block}: {e}",
                        exc_info=True,
                    )

                    # Exponential backoff with max delay
                    delay = min(60, 2**consecutive_errors)
                    safe_print_unicode(
                        f"{LogStyle.YELLOW}Retrying in {delay} seconds... (attempt {consecutive_errors}){LogStyle.ENDC}"
                    )
                    await asyncio.sleep(delay)

                    # Re-check connection after multiple failures
                    if consecutive_errors > 5:
                        if not w3.is_connected():
                            safe_print_unicode(
                                f"{LogStyle.RED}Lost connection to RPC. Attempting to reconnect...{LogStyle.ENDC}"
                            )
                            blockchain_logger.warning(
                                "Lost RPC connection, attempting reconnect"
                            )
                            await asyncio.sleep(5)
                    break  # Break inner loop to re-check latest block

            # Sleep before next check
            await asyncio.sleep(CONFIG["blockchain"]["poll_interval"])

        except Exception as e:
            safe_print_unicode(
                f"\n{LogStyle.RED}Critical error in token monitor: {e}{LogStyle.ENDC}"
            )
            blockchain_logger.error(
                f"Critical error in token monitor: {e}", exc_info=True
            )
            await asyncio.sleep(10)


def monitor_new_tokens():
    """Wrapper to run async monitor in sync context"""
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(monitor_new_tokens_async())
    finally:
        loop.close()


# ==============================================================================
# --- MAIN EXECUTION ---
# ==============================================================================

if __name__ == "__main__":
    safe_print_unicode(
        f"{LogStyle.HEADER}Starting Farcaster Token Monitor...{LogStyle.ENDC}"
    )
    main_logger.info("Starting Farcaster Token Monitor")

    # Display test mode warning
    if test_mode_active:
        safe_print_unicode(f"\n{LogStyle.YELLOW}{'='*60}{LogStyle.ENDC}")
        safe_print_unicode(
            f"{LogStyle.BOLD}{LogStyle.YELLOW}🧪 TEST MODE ACTIVE 🧪{LogStyle.ENDC}"
        )
        test_config = get_test_mode_config()
        safe_print_unicode(
            f"{LogStyle.YELLOW}Will buy the next {test_config['interface_to_test']} token and exit{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"{LogStyle.YELLOW}Amount: {test_config['buy_amount_eth']} ETH at {test_config['gas_gwei']} gwei{LogStyle.ENDC}"
        )
        safe_print_unicode(f"{LogStyle.YELLOW}{'='*60}{LogStyle.ENDC}\n")

    # Display Bankr mode status
    bankr_config = get_bankr_mode_config()
    if bankr_config["enabled"]:
        safe_print_unicode(f"\n{LogStyle.YELLOW}{'='*60}{LogStyle.ENDC}")
        safe_print_unicode(
            f"{LogStyle.BOLD}{LogStyle.YELLOW}💎 BANKR MODE ACTIVE 💎{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"{LogStyle.YELLOW}Will buy {'ALL' if not bankr_config['ticker_filter'] else bankr_config['ticker_filter']} Bankr tokens{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"{LogStyle.YELLOW}Amount: {bankr_config['buy_amount_eth']} ETH at {bankr_config['gas_gwei']} gwei{LogStyle.ENDC}"
        )
        safe_print_unicode(f"{LogStyle.YELLOW}{'='*60}{LogStyle.ENDC}\n")

    # Load existing tracked data if available
    load_tracked_data()

    # Load seen data (these functions will create files if they don't exist)
    load_seen_fids()
    load_seen_wallets()
    safe_print_unicode(
        f"{LogStyle.GREEN}✅ Loaded {len(seen_fids)} FIDs with existing tokens{LogStyle.ENDC}"
    )
    safe_print_unicode(
        f"{LogStyle.GREEN}✅ Loaded {len(seen_wallets)} wallets with existing tokens{LogStyle.ENDC}"
    )

    # Display autobuy configuration or test mode
    if monitoring_mode_active:
        safe_print_unicode(
            f"\n{LogStyle.BOLD}{LogStyle.YELLOW}📊 MONITORING MODE{LogStyle.ENDC}"
        )
        safe_print_unicode(
            f"{LogStyle.YELLOW}Autobuy is DISABLED - Monitoring only{LogStyle.ENDC}\n"
        )
    elif test_mode_active:
        if not PRIVATE_KEY:
            safe_print_unicode(
                f"{LogStyle.RED}❌ TEST MODE ERROR - No private key loaded!{LogStyle.ENDC}"
            )
            sys.exit(1)
    else:
        autobuy_config = get_autobuy_config()
        if PRIVATE_KEY and autobuy_config["enabled"]:
            safe_print_unicode(
                f"\n{LogStyle.BOLD}{LogStyle.CYAN}🎯 AUTOBUY CONFIGURATION{LogStyle.ENDC}"
            )
            safe_print_unicode(f"{LogStyle.CYAN}{'='*50}{LogStyle.ENDC}")

            # Basic settings
            safe_print_unicode(f"{LogStyle.CYAN}Basic Settings:{LogStyle.ENDC}")
            safe_print_unicode(
                f"  • Min followers: {autobuy_config['min_followers']:,}"
            )
            safe_print_unicode(f"  • Slippage: {autobuy_config['slippage']}%")

            # Tier settings
            safe_print_unicode(f"\n{LogStyle.CYAN}Follower Tiers:{LogStyle.ENDC}")

            # Default tier
            safe_print_unicode(
                f"\n  {LogStyle.BOLD}DEFAULT TIER{LogStyle.ENDC} (< {autobuy_config['high_follower_threshold']:,} followers):"
            )
            safe_print_unicode(
                f"    • Buy amount: {autobuy_config['default_buy_amount_eth']} ETH"
            )
            safe_print_unicode(
                f"    • Gas: {autobuy_config['default_gas_gwei']}-{autobuy_config['max_gas_gwei']} gwei (scaled)"
            )
            safe_print_unicode(f"    • Token limit: 1 per FID/wallet")

            # High follower tier
            safe_print_unicode(
                f"\n  {LogStyle.BOLD}HIGH FOLLOWER TIER{LogStyle.ENDC} ({autobuy_config['high_follower_threshold']:,}+ followers):"
            )
            safe_print_unicode(
                f"    • Buy amount: {autobuy_config['high_follower_buy_amount_eth']} ETH"
            )
            safe_print_unicode(
                f"    • Gas: Scaled up to {autobuy_config['max_gas_gwei']} gwei"
            )
            safe_print_unicode(f"    • Token limit: 1 per FID/wallet")

            # Mega follower tier (10k+)
            safe_print_unicode(
                f"\n  {LogStyle.BOLD}🌟 MEGA FOLLOWER TIER{LogStyle.ENDC} ({autobuy_config['mega_follower_threshold']:,}+ followers):"
            )
            safe_print_unicode(
                f"    • Buy amount: {autobuy_config['mega_follower_buy_amount_eth']} ETH"
            )
            safe_print_unicode(
                f"    • Gas: {autobuy_config['mega_follower_gas_gwei']} gwei"
            )
            safe_print_unicode(
                f"    • Token limit: Up to {autobuy_config['mega_follower_max_previous_tokens']} per FID/wallet"
            )
            safe_print_unicode(f"    • Test tokens: Not counted")

            # Ultra follower tier (50k+)
            safe_print_unicode(
                f"\n  {LogStyle.BOLD}🌟🌟 ULTRA FOLLOWER TIER{LogStyle.ENDC} ({autobuy_config.get('ultra_follower_threshold', 50000):,}+ followers):"
            )
            safe_print_unicode(
                f"    • Buy amount: {autobuy_config.get('ultra_follower_buy_amount_eth', 5.0)} ETH"
            )
            safe_print_unicode(
                f"    • Gas: {autobuy_config.get('ultra_follower_gas_gwei', 1000)} gwei"
            )
            safe_print_unicode(f"    • Token limit: UNLIMITED")
            safe_print_unicode(
                f"    • Test tokens: {'COUNTED & BOUGHT' if autobuy_config.get('ultra_follower_count_test_tokens', True) else 'Not counted'}"
            )

            safe_print_unicode(f"{LogStyle.CYAN}{'='*50}{LogStyle.ENDC}\n")
        else:
            if not PRIVATE_KEY:
                safe_print_unicode(
                    f"\n{LogStyle.YELLOW}⚠️ AUTOBUY DISABLED - No private key loaded{LogStyle.ENDC}"
                )
                safe_print_unicode(
                    f"{LogStyle.YELLOW}   Create pk.json with your private key to enable autobuy{LogStyle.ENDC}\n"
                )
            else:
                safe_print_unicode(
                    f"\n{LogStyle.YELLOW}⚠️ AUTOBUY DISABLED in config{LogStyle.ENDC}"
                )
                safe_print_unicode(
                    f"{LogStyle.YELLOW}   Set 'enabled': true in config.json to enable{LogStyle.ENDC}\n"
                )

    # Start buy RPC monitor thread if configured
    if CONFIG.get("blockchain", {}).get("buy_rpc_url"):
        buy_rpc_thread = threading.Thread(
            target=run_buy_rpc_monitor, daemon=True, name="BuyRPCMonitor"
        )
        buy_rpc_thread.start()

    # Start background sync thread
    safe_print_unicode(
        f"{LogStyle.CYAN}Starting background Farcaster sync...{LogStyle.ENDC}"
    )
    farcaster_thread = threading.Thread(
        target=run_farcaster_tracking_cycle, daemon=True, name="FarcasterSync"
    )
    farcaster_thread.start()

    try:
        monitor_new_tokens()
    except KeyboardInterrupt:
        safe_print_unicode(
            f"\n\n{LogStyle.YELLOW}🛑 Monitor stopped by user. Exiting.{LogStyle.ENDC}"
        )
        main_logger.info("Monitor stopped by user")
        sys.exit(0)
    except Exception as e:
        main_logger.critical(f"Unhandled exception in main: {e}", exc_info=True)
        sys.exit(1)
