# aggregators/uniswapv4.py
# Updated to use ClankerSwapV4 contract

import json
import time
import asyncio
from decimal import Decimal, getcontext
from web3 import Web3
from eth_account import Account
import logging
from typing import Optional, Dict

# Set decimal precision
getcontext().prec = 50

logger = logging.getLogger("uniswapv4")

# ============================================
# CONTRACT ADDRESSES (Base Mainnet)
# ============================================

# YOUR NEW SWAP CONTRACT - deployed via Remix
SWAP_CONTRACT = Web3.to_checksum_address(
    "0x34046d64c57e6cf333123325d403e073596c25b2"  # Your deployed contract!
)

# Standard addresses
WETH_ADDRESS = Web3.to_checksum_address("0x4200000000000000000000000000000000000006")

# Clanker V4 hook - all Clanker V4 tokens use Dynamic Fee
CLANKER_HOOK = Web3.to_checksum_address("0x34a45c6B61876d739400Bd71228CbcbD4F53E8cC")

# ============================================
# ABIs
# ============================================

# Your ClankerSwapV4 contract ABI
SWAP_CONTRACT_ABI = [
    {
        "inputs": [
            {"internalType": "address", "name": "tokenAddress", "type": "address"},
            {"internalType": "uint256", "name": "minAmountOut", "type": "uint256"},
            {"internalType": "uint256", "name": "deadline", "type": "uint256"},
            {"internalType": "address", "name": "hookAddress", "type": "address"}
        ],
        "name": "buyWithETH",
        "outputs": [{"internalType": "uint256", "name": "amountOut", "type": "uint256"}],
        "stateMutability": "payable",
        "type": "function"
    },
    {
        "inputs": [
            {"internalType": "address", "name": "tokenAddress", "type": "address"},
            {"internalType": "uint256", "name": "amountIn", "type": "uint256"},
            {"internalType": "uint256", "name": "minAmountOut", "type": "uint256"},
            {"internalType": "uint256", "name": "deadline", "type": "uint256"},
            {"internalType": "address", "name": "hookAddress", "type": "address"}
        ],
        "name": "sellForETH",
        "outputs": [{"internalType": "uint256", "name": "amountOut", "type": "uint256"}],
        "stateMutability": "nonpayable",
        "type": "function"
    },
    {
        "inputs": [
            {"internalType": "address", "name": "tokenAddress", "type": "address"},
            {"internalType": "address", "name": "hookAddress", "type": "address"}
        ],
        "name": "getPoolId",
        "outputs": [{"internalType": "bytes32", "name": "", "type": "bytes32"}],
        "stateMutability": "pure",
        "type": "function"
    }
]

ERC20_ABI = [
    {
        "inputs": [
            {"internalType": "address", "name": "spender", "type": "address"},
            {"internalType": "uint256", "name": "amount", "type": "uint256"},
        ],
        "name": "approve",
        "outputs": [{"internalType": "bool", "name": "", "type": "bool"}],
        "stateMutability": "nonpayable",
        "type": "function",
    },
    {
        "inputs": [
            {"internalType": "address", "name": "owner", "type": "address"},
            {"internalType": "address", "name": "spender", "type": "address"},
        ],
        "name": "allowance",
        "outputs": [{"internalType": "uint256", "name": "", "type": "uint256"}],
        "stateMutability": "view",
        "type": "function",
    },
    {
        "inputs": [{"internalType": "address", "name": "account", "type": "address"}],
        "name": "balanceOf",
        "outputs": [{"internalType": "uint256", "name": "", "type": "uint256"}],
        "stateMutability": "view",
        "type": "function",
    },
    {
        "inputs": [],
        "name": "decimals",
        "outputs": [{"internalType": "uint8", "name": "", "type": "uint8"}],
        "stateMutability": "view",
        "type": "function",
    },
    {
        "inputs": [],
        "name": "symbol",
        "outputs": [{"internalType": "string", "name": "", "type": "string"}],
        "stateMutability": "view",
        "type": "function",
    },
]

buy_lock = asyncio.Lock()


async def check_token_balance(
    token_contract,
    wallet_address: str,
    initial_balance: int,
    token_symbol: str,
    decimal_places: int = 18,
) -> Optional[Decimal]:
    """Check if token balance increased"""
    try:
        current_balance = token_contract.functions.balanceOf(wallet_address).call()
        if current_balance > initial_balance:
            tokens_received = current_balance - initial_balance
            tokens_decimal = Decimal(str(tokens_received)) / Decimal(10**decimal_places)
            return tokens_decimal
    except:
        pass
    return None


async def buy_async(
    private_key,
    amount_eth,
    token_address,
    slippage,
    buy_rpc_url,
    gas_price_gwei,
    pool_data=None,
    confirmation_callback=None,
    skip_auction_wait=False,
    auction_wait_timeout=300,
    max_blocks_to_try=150,
    v4_gas_config=None,
    follower_count=0,
    v4_bid_config=None,
    hook_address=None,  # Optional: custom hook address
):
    """
    Buy tokens using ClankerSwapV4 contract

    This is MUCH simpler than the old auction system:
    1. Send ETH to the contract
    2. Contract wraps ETH -> WETH
    3. Contract swaps WETH -> Token via V4 PoolManager
    4. You receive tokens
    """

    async with buy_lock:
        try:
            # Connect to RPC
            web3 = Web3(Web3.HTTPProvider(buy_rpc_url))
            if not web3.is_connected():
                return {"error": "Failed to connect to RPC", "status": "error"}

            # Setup wallet
            account = Account.from_key(private_key)
            wallet_address = account.address
            token_address = Web3.to_checksum_address(token_address)

            logger.info(f"Buying {token_address} with {amount_eth} ETH")
            logger.info(f"   Wallet: {wallet_address}")

            # Get swap contract
            swap_contract = web3.eth.contract(
                address=SWAP_CONTRACT,
                abi=SWAP_CONTRACT_ABI
            )

            # Get token contract for balance checking
            token_contract = web3.eth.contract(address=token_address, abi=ERC20_ABI)

            try:
                initial_balance = token_contract.functions.balanceOf(wallet_address).call()
                token_symbol = token_contract.functions.symbol().call()
                token_decimals = token_contract.functions.decimals().call()
            except:
                initial_balance = 0
                token_symbol = "TOKEN"
                token_decimals = 18

            logger.info(f"   Token: {token_symbol}")
            logger.info(f"   Initial balance: {initial_balance}")

            # Check ETH balance
            eth_balance = web3.eth.get_balance(wallet_address)
            amount_in_wei = web3.to_wei(amount_eth, "ether")

            if eth_balance < amount_in_wei:
                return {
                    "error": f"Insufficient ETH. Have {Web3.from_wei(eth_balance, 'ether')}, need {amount_eth}",
                    "status": "error",
                }

            # Calculate slippage (minAmountOut)
            # For now, set to 0 (no slippage protection) - you can improve this
            min_amount_out = 0

            # Deadline: 5 minutes from now
            deadline = int(time.time()) + 300

            # Hook address: use Clanker Dynamic Fee hook
            hook = hook_address if hook_address else CLANKER_HOOK

            # Gas price logic
            if gas_price_gwei and gas_price_gwei > 0:
                gas_price = Web3.to_wei(gas_price_gwei, "gwei")
            else:
                # Use network gas price with small bump
                gas_price = int(web3.eth.gas_price * 1.1)

            logger.info(f"Gas price: {Web3.from_wei(gas_price, 'gwei')} gwei")

            # Get nonce
            nonce = web3.eth.get_transaction_count(wallet_address)

            # Build transaction
            tx = swap_contract.functions.buyWithETH(
                token_address,      # Token to buy
                min_amount_out,     # Minimum tokens to receive
                deadline,           # Transaction deadline
                hook                # Hook address
            ).build_transaction({
                "from": wallet_address,
                "value": amount_in_wei,  # ETH to spend
                "gas": 500000,           # Gas limit
                "gasPrice": gas_price,
                "nonce": nonce,
                "chainId": 8453          # Base
            })

            # Sign and send
            signed_tx = web3.eth.account.sign_transaction(tx, account.key)
            tx_hash = web3.eth.send_raw_transaction(signed_tx.rawTransaction)

            logger.info(f"Transaction sent: {tx_hash.hex()}")
            logger.info(f"   https://basescan.org/tx/{tx_hash.hex()}")

            # Wait for receipt
            try:
                receipt = web3.eth.wait_for_transaction_receipt(tx_hash, timeout=120)

                if receipt["status"] == 1:
                    # Success! Check how many tokens we received
                    await asyncio.sleep(1)  # Small delay for balance to update

                    tokens_received = await check_token_balance(
                        token_contract,
                        wallet_address,
                        initial_balance,
                        token_symbol,
                        token_decimals,
                    )

                    if tokens_received:
                        logger.info(f"SUCCESS! Received {tokens_received} {token_symbol}")

                        if confirmation_callback:
                            await confirmation_callback({
                                "status": "success",
                                "buy_hash": tx_hash.hex(),
                                "received": str(tokens_received),
                                "message": f"Bought {tokens_received} {token_symbol}!",
                            })

                        return {
                            "hash": tx_hash.hex(),
                            "received": str(tokens_received),
                            "status": "success",
                            "protocol": "v4_direct",
                            "gas_used": receipt["gasUsed"],
                        }
                    else:
                        # Transaction succeeded but couldn't read balance
                        logger.info(f"Transaction succeeded (check balance manually)")
                        return {
                            "hash": tx_hash.hex(),
                            "status": "success",
                            "protocol": "v4_direct",
                            "gas_used": receipt["gasUsed"],
                        }
                else:
                    # Transaction failed
                    logger.error(f"Transaction failed!")
                    return {
                        "hash": tx_hash.hex(),
                        "error": "Transaction reverted",
                        "status": "error",
                        "gas_used": receipt["gasUsed"],
                    }

            except Exception as e:
                logger.error(f"Error waiting for receipt: {e}")
                return {
                    "hash": tx_hash.hex(),
                    "error": f"Receipt error: {str(e)}",
                    "status": "pending",
                }

        except Exception as e:
            logger.error(f"Buy error: {e}", exc_info=True)
            return {"error": str(e), "status": "error"}


def buy(
    private_key,
    amount_eth,
    token_address,
    slippage,
    buy_rpc_url,
    gas_price_gwei,
    pool_data=None,
):
    """Sync wrapper for buy_async"""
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


# ============================================
# SELL FUNCTIONS
# ============================================

async def sell_async(
    private_key,
    amount_tokens,  # Amount of tokens to sell (in human readable, e.g., 1000.5)
    token_address,
    slippage,
    sell_rpc_url,
    gas_price_gwei,
    min_eth_out=0,
    hook_address=None,
):
    """
    Sell tokens for ETH using ClankerSwapV4 contract

    NOTE: You must approve the swap contract to spend your tokens first!
    """

    try:
        # Connect
        web3 = Web3(Web3.HTTPProvider(sell_rpc_url))
        if not web3.is_connected():
            return {"error": "Failed to connect to RPC", "status": "error"}

        # Setup
        account = Account.from_key(private_key)
        wallet_address = account.address
        token_address = Web3.to_checksum_address(token_address)

        # Get contracts
        swap_contract = web3.eth.contract(address=SWAP_CONTRACT, abi=SWAP_CONTRACT_ABI)
        token_contract = web3.eth.contract(address=token_address, abi=ERC20_ABI)

        # Get token info
        try:
            token_symbol = token_contract.functions.symbol().call()
            token_decimals = token_contract.functions.decimals().call()
        except:
            token_symbol = "TOKEN"
            token_decimals = 18

        # Convert amount to wei
        amount_in_wei = int(Decimal(str(amount_tokens)) * Decimal(10**token_decimals))

        logger.info(f"Selling {amount_tokens} {token_symbol} for ETH")

        # Check token balance
        token_balance = token_contract.functions.balanceOf(wallet_address).call()
        if token_balance < amount_in_wei:
            return {
                "error": f"Insufficient {token_symbol}. Have {token_balance}, need {amount_in_wei}",
                "status": "error",
            }

        # Check/set approval
        current_allowance = token_contract.functions.allowance(
            wallet_address, SWAP_CONTRACT
        ).call()

        if current_allowance < amount_in_wei:
            logger.info(f"Approving {token_symbol} for swap contract...")

            approve_tx = token_contract.functions.approve(
                SWAP_CONTRACT,
                2**256 - 1  # Infinite approval
            ).build_transaction({
                "from": wallet_address,
                "gas": 100000,
                "gasPrice": Web3.to_wei(0.01, "gwei"),
                "nonce": web3.eth.get_transaction_count(wallet_address),
                "chainId": 8453
            })

            signed = web3.eth.account.sign_transaction(approve_tx, account.key)
            approve_hash = web3.eth.send_raw_transaction(signed.rawTransaction)
            logger.info(f"   Approval tx: {approve_hash.hex()}")
            web3.eth.wait_for_transaction_receipt(approve_hash, timeout=60)
            logger.info(f"   Approved!")

        # Get initial ETH balance
        initial_eth = web3.eth.get_balance(wallet_address)

        # Deadline and hook
        deadline = int(time.time()) + 300
        hook = hook_address if hook_address else CLANKER_HOOK
        min_out = Web3.to_wei(min_eth_out, "ether") if min_eth_out else 0

        # Gas price
        if gas_price_gwei and gas_price_gwei > 0:
            gas_price = Web3.to_wei(gas_price_gwei, "gwei")
        else:
            gas_price = int(web3.eth.gas_price * 1.1)

        # Build sell transaction
        tx = swap_contract.functions.sellForETH(
            token_address,
            amount_in_wei,
            min_out,
            deadline,
            hook
        ).build_transaction({
            "from": wallet_address,
            "gas": 500000,
            "gasPrice": gas_price,
            "nonce": web3.eth.get_transaction_count(wallet_address),
            "chainId": 8453
        })

        # Sign and send
        signed_tx = web3.eth.account.sign_transaction(tx, account.key)
        tx_hash = web3.eth.send_raw_transaction(signed_tx.rawTransaction)

        logger.info(f"Sell tx sent: {tx_hash.hex()}")

        # Wait for receipt
        receipt = web3.eth.wait_for_transaction_receipt(tx_hash, timeout=120)

        if receipt["status"] == 1:
            # Check ETH received
            final_eth = web3.eth.get_balance(wallet_address)
            eth_received = final_eth - initial_eth + (receipt["gasUsed"] * gas_price)
            eth_received_decimal = Web3.from_wei(eth_received, "ether")

            logger.info(f"SUCCESS! Received ~{eth_received_decimal} ETH")

            return {
                "hash": tx_hash.hex(),
                "received_eth": str(eth_received_decimal),
                "status": "success",
                "protocol": "v4_direct",
            }
        else:
            logger.error(f"Sell transaction failed!")
            return {
                "hash": tx_hash.hex(),
                "error": "Transaction reverted",
                "status": "error",
            }

    except Exception as e:
        logger.error(f"Sell error: {e}", exc_info=True)
        return {"error": str(e), "status": "error"}


def sell(
    private_key,
    amount_tokens,
    token_address,
    slippage,
    sell_rpc_url,
    gas_price_gwei,
):
    """Sync wrapper for sell_async"""
    loop = None
    try:
        loop = asyncio.get_event_loop()
    except RuntimeError:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)

    return loop.run_until_complete(
        sell_async(
            private_key,
            amount_tokens,
            token_address,
            slippage,
            sell_rpc_url,
            gas_price_gwei,
        )
    )
