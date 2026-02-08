import json
import time
import asyncio
from decimal import Decimal, getcontext
from web3 import Web3
from eth_account import Account
import logging

# Set decimal precision to handle large numbers with exact precision
getcontext().prec = 50

logger = logging.getLogger("uniswapv3")


# Contract addresses on Base
SWAP_ROUTER_02 = "0x2626664c2603336E57B271c5C0b26F421741e481"  # SwapRouter02 on Base
V3_FACTORY = "0x33128a8fC17869897dcE68Ed026d694621f6FDfD"  # Uniswap V3 Factory on Base
WETH_ADDRESS = "0x4200000000000000000000000000000000000006"  # WETH on Base

# ALL TOKENS ARE 18 DECIMALS - NO NEED TO CHECK
TOKEN_DECIMALS = 18

# Common V3 fee tiers (in basis points)
FEE_TIERS = [100, 500, 3000, 10000]  # 0.01%, 0.05%, 0.3%, 1%

# SwapRouter02 ABI (key functions only)
SWAP_ROUTER_ABI = [
    {
        "inputs": [
            {
                "components": [
                    {"internalType": "address", "name": "tokenIn", "type": "address"},
                    {"internalType": "address", "name": "tokenOut", "type": "address"},
                    {"internalType": "uint24", "name": "fee", "type": "uint24"},
                    {"internalType": "address", "name": "recipient", "type": "address"},
                    {"internalType": "uint256", "name": "amountIn", "type": "uint256"},
                    {
                        "internalType": "uint256",
                        "name": "amountOutMinimum",
                        "type": "uint256",
                    },
                    {
                        "internalType": "uint160",
                        "name": "sqrtPriceLimitX96",
                        "type": "uint160",
                    },
                ],
                "internalType": "struct IV3SwapRouter.ExactInputSingleParams",
                "name": "params",
                "type": "tuple",
            }
        ],
        "name": "exactInputSingle",
        "outputs": [
            {"internalType": "uint256", "name": "amountOut", "type": "uint256"}
        ],
        "stateMutability": "payable",
        "type": "function",
    },
]

# ERC20 ABI for token operations
ERC20_ABI = [
    {
        "inputs": [{"internalType": "address", "name": "account", "type": "address"}],
        "name": "balanceOf",
        "outputs": [{"internalType": "uint256", "name": "", "type": "uint256"}],
        "stateMutability": "view",
        "type": "function",
    },
]


def find_best_path(token_address, pool_data, is_buy=True):
    """Find the best trading path for a token using provided pool data"""
    token_address = token_address.lower()
    weth_address = WETH_ADDRESS.lower()

    # Get fee from pool_data if available, otherwise default to 1%
    fee = 10000  # Default 1%

    if pool_data:
        # Extract fee from pool_data if available
        pool_fee = pool_data.get("fee")
        if pool_fee:
            fee = pool_fee
            logger.info(f"Using fee from pool_data: {fee}")

    # ALWAYS use direct WETH -> token path (as per user instruction)
    logger.info(f"Using direct WETH pair with fee {fee}")

    return {
        "type": "direct",
        "tokens": (
            [WETH_ADDRESS, token_address] if is_buy else [token_address, WETH_ADDRESS]
        ),
        "fees": [fee],
        "path": None,
    }


def calculate_min_amount_out(amount_in, slippage):
    """Calculate minimum amount out considering slippage"""
    # ALWAYS use minimum possible value (1) for infinite slippage
    return 0


def parse_swap_amounts_from_logs(receipt, token_address, wallet_address, is_buy=True):
    """Parse exact swap amounts from transaction logs with improved precision"""
    try:
        # ERC20 Transfer event signature
        transfer_topic = (
            "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
        )

        token_address = token_address.lower()
        wallet_address = wallet_address.lower()

        token_received = 0

        logger.info(
            f"Parsing logs for {'buy' if is_buy else 'sell'}, wallet: {wallet_address}"
        )
        logger.info(f"Looking for token: {token_address}")
        logger.info(f"Total logs to process: {len(receipt.logs)}")

        for i, log in enumerate(receipt.logs):
            contract_address = log.address.lower()

            # Handle Transfer events
            if len(log.topics) >= 3 and log.topics[0].hex().lower() == transfer_topic:
                from_address = "0x" + log.topics[1].hex()[-40:]
                to_address = "0x" + log.topics[2].hex()[-40:]

                # Parse amount from data field
                if log.data and len(log.data) >= 2:
                    try:
                        amount = int(log.data.hex(), 16)
                    except ValueError:
                        logger.warning(
                            f"Failed to parse amount from log {i}: {log.data.hex()}"
                        )
                        continue
                else:
                    logger.warning(f"Log {i} has no data field")
                    continue

                logger.info(
                    f"Log {i}: Transfer from {from_address} to {to_address}, amount: {amount}, contract: {contract_address}"
                )

                if is_buy:
                    # Look for token transfer TO wallet
                    if (
                        contract_address == token_address
                        and to_address.lower() == wallet_address
                    ):
                        token_received = max(
                            token_received, amount
                        )  # Take the largest transfer (in case of multiple)
                        logger.info(f"Found token transfer to wallet: {amount}")

        result = {"token_received": token_received, "eth_received": 0}

        logger.info(f"Final parsed amounts: {result}")
        return result

    except Exception as e:
        logger.error(f"Error parsing swap amounts from logs: {e}")
        return {"token_received": 0, "eth_received": 0}


async def send_transaction_with_retry(web3, signed_txn, max_retries=3, retry_delay=1):
    """Send transaction with retry mechanism and monitoring"""
    first_successful_hash = None  # Store the first successful transaction hash

    for attempt in range(max_retries):
        try:
            tx_hash = web3.eth.send_raw_transaction(signed_txn.rawTransaction)
            logger.info(f"Transaction sent (attempt {attempt + 1}): {tx_hash.hex()}")

            # Store first successful hash
            if first_successful_hash is None:
                first_successful_hash = tx_hash

            # SIMPLIFIED: Just return hash immediately after successful send
            logger.info(f"Transaction sent successfully: {tx_hash.hex()}")
            return tx_hash

        except Exception as e:
            logger.error(f"Transaction send attempt {attempt + 1} failed: {e}")
            if "already known" in str(e).lower() or "nonce too low" in str(e).lower():
                # Transaction was already sent successfully - return the first hash
                if first_successful_hash:
                    logger.info(
                        f"✅ Transaction already known - returning first successful hash: {first_successful_hash.hex()}"
                    )
                    return first_successful_hash
                else:
                    logger.warning(
                        f"Transaction already known but no previous hash stored: {e}"
                    )

            if attempt < max_retries - 1:
                await asyncio.sleep(retry_delay)
                continue
            else:
                raise e

    raise Exception("All transaction send attempts failed")


async def buy_async(
    private_key,
    amount_eth,
    token_address,
    slippage,
    buy_rpc_url,
    gas_price_gwei,
    pool_data=None,
    confirmation_callback=None,
):
    """Buy tokens with ETH using Uniswap V3 - simplified version without approval"""
    try:
        web3 = Web3(Web3.HTTPProvider(buy_rpc_url))
        if not web3.is_connected():
            return {"error": "Failed to connect to RPC"}

        # Setup account
        account = Account.from_key(private_key)
        wallet_address = account.address

        # Convert ETH amount to wei
        amount_in_wei = web3.to_wei(amount_eth, "ether")

        # Get trading path
        path_info = find_best_path(token_address, pool_data, is_buy=True)
        logger.info(f"Buy path info: {path_info}")

        # Setup router contract
        router_contract = web3.eth.contract(
            address=Web3.to_checksum_address(SWAP_ROUTER_02), abi=SWAP_ROUTER_ABI
        )

        # No need to get token decimals - always 18
        token_decimals = TOKEN_DECIMALS

        # Calculate minimum amount out (better estimate)
        estimated_out = amount_in_wei // 100000  # Rough estimate
        min_amount_out = calculate_min_amount_out(estimated_out, slippage)

        # Get nonce
        nonce = web3.eth.get_transaction_count(wallet_address)

        # Calculate gas fees from fixed gas price
        base_fee = Web3.to_wei(gas_price_gwei, "gwei")
        max_fee_per_gas = base_fee
        max_priority_fee_per_gas = base_fee

        # Build buy transaction - Direct swap ETH -> Token via WETH
        swap_params = {
            "tokenIn": Web3.to_checksum_address(WETH_ADDRESS),
            "tokenOut": Web3.to_checksum_address(token_address),
            "fee": path_info["fees"][0],
            "recipient": wallet_address,
            "amountIn": amount_in_wei,
            "amountOutMinimum": min_amount_out,
            "sqrtPriceLimitX96": 0,  # No price limit
        }

        buy_txn = router_contract.functions.exactInputSingle(
            swap_params
        ).build_transaction(
            {
                "from": wallet_address,
                "value": amount_in_wei,  # ETH amount
                "gas": 800000,  # Conservative gas limit
                "maxFeePerGas": max_fee_per_gas,
                "maxPriorityFeePerGas": max_priority_fee_per_gas,
                "chainId": 8453,
                "type": 2,
                "nonce": nonce,
            }
        )

        # Sign and send buy transaction
        signed_buy = web3.eth.account.sign_transaction(buy_txn, private_key)
        buy_hash = await send_transaction_with_retry(web3, signed_buy)

        logger.info(f"🚀 Buy transaction sent: {buy_hash.hex()}")

        # Wait for buy confirmation
        receipt = web3.eth.wait_for_transaction_receipt(buy_hash, timeout=180)

        if receipt.status == 1:
            # Parse exact amounts from transaction logs
            parsed_amounts = parse_swap_amounts_from_logs(
                receipt, token_address, wallet_address, is_buy=True
            )
            tokens_received_wei = parsed_amounts["token_received"]

            # Try multiple methods to get the most accurate amount
            if tokens_received_wei > 0:
                # Method 1: From logs (most accurate) - Use Decimal for exact precision
                received_tokens_decimal = Decimal(str(tokens_received_wei)) / Decimal(
                    10**token_decimals
                )
                logger.info(
                    f"Buy successful: received {received_tokens_decimal} tokens (exact from logs, raw: {tokens_received_wei})"
                )
            else:
                # Method 2: Fallback to balance check
                logger.warning("No token transfer found in logs, using balance method")
                try:
                    # Setup token contract
                    token_contract = web3.eth.contract(
                        address=Web3.to_checksum_address(token_address), abi=ERC20_ABI
                    )
                    # Get current balance
                    current_balance = token_contract.functions.balanceOf(
                        wallet_address
                    ).call()
                    tokens_received_wei = current_balance
                    received_tokens_decimal = Decimal(str(current_balance)) / Decimal(
                        10**token_decimals
                    )
                    logger.info(
                        f"Buy successful: received {received_tokens_decimal} tokens (from balance, raw: {current_balance})"
                    )
                except Exception as e:
                    logger.error(f"Failed to get token balance: {e}")
                    tokens_received_wei = 0
                    received_tokens_decimal = Decimal("0")

            # Format to avoid scientific notation for token amounts
            if received_tokens_decimal == 0:
                received_tokens_formatted = "0"
            else:
                # Use normalize() to remove trailing zeros but preserve ALL precision
                normalized_tokens = received_tokens_decimal.normalize()
                str_tokens = str(normalized_tokens)

                # If scientific notation, manually convert to fixed point WITHOUT losing precision
                if "E" in str_tokens or "e" in str_tokens:
                    # Parse scientific notation manually to preserve all digits
                    if "E" in str_tokens:
                        mantissa, exponent = str_tokens.split("E")
                    else:
                        mantissa, exponent = str_tokens.split("e")

                    exponent = int(exponent)

                    # Handle sign
                    if mantissa.startswith("-"):
                        sign = "-"
                        mantissa = mantissa[1:]
                    else:
                        sign = ""

                    # Remove decimal point from mantissa if present
                    if "." in mantissa:
                        integer_part, fractional_part = mantissa.split(".")
                        digits = integer_part + fractional_part
                        decimal_offset = len(fractional_part)
                    else:
                        digits = mantissa
                        decimal_offset = 0

                    # Calculate new decimal position
                    new_decimal_pos = len(digits) - decimal_offset + exponent

                    if new_decimal_pos <= 0:
                        # Decimal point is before all digits
                        received_tokens_formatted = (
                            sign + "0." + "0" * (-new_decimal_pos) + digits
                        )
                    elif new_decimal_pos >= len(digits):
                        # Decimal point is after all digits
                        received_tokens_formatted = (
                            sign + digits + "0" * (new_decimal_pos - len(digits))
                        )
                    else:
                        # Decimal point is within the digits
                        received_tokens_formatted = (
                            sign
                            + digits[:new_decimal_pos]
                            + "."
                            + digits[new_decimal_pos:]
                        )
                else:
                    # No scientific notation, use as-is
                    received_tokens_formatted = str_tokens

            # Ensure we have valid amounts
            if tokens_received_wei <= 0:
                logger.error(
                    "Could not determine tokens received - this shouldn't happen!"
                )
                return {
                    "error": "Could not determine tokens received",
                    "hash": buy_hash.hex(),
                    "status": "failed",
                }

            # Send callback about buy success if provided
            if confirmation_callback:
                await confirmation_callback(
                    {
                        "status": "success",
                        "buy_hash": buy_hash.hex(),
                        "received": received_tokens_formatted,
                        "message": "Buy successful",
                    }
                )

            # RETURN SUCCESS IMMEDIATELY
            result = {
                "hash": buy_hash.hex(),
                "received": received_tokens_formatted,
                "received_raw": str(tokens_received_wei),
                "status": "success",
            }

            return result
        else:
            return {
                "error": "Buy transaction failed",
                "hash": buy_hash.hex(),
                "status": "failed",
            }

    except Exception as e:
        logger.error(f"Error in buy function: {e}")
        return {"error": str(e)}


def buy(
    private_key,
    amount_eth,
    token_address,
    slippage,
    buy_rpc_url,
    gas_price_gwei,
    pool_data=None,
):
    """Sync wrapper for buy function"""
    loop = None
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

    return loop.run_until_complete(
        buy_async(
            private_key,
            amount_eth,
            token_address,
            slippage,
            buy_rpc_url,
            gas_price_gwei,
            pool_data,
        )
    )
