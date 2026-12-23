"""Optional reproducible scale fixture; prints SQL and never connects to a database."""
import random
import sys

SEED = 20261208


def main() -> None:
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 100
    if count < 0 or count > 10000:
        raise ValueError("count must be between 0 and 10000")
    rng = random.Random(SEED)
    print(f"-- seed={SEED}; rows={count}; append only to isolated commerce_lab fixture")
    for offset in range(count):
        order_id = 1000 + offset
        user_id = rng.choice((1, 2, 3))
        address_id = {1: rng.choice((1, 2)), 2: 3, 3: 4}[user_id]
        sku_id = rng.choice((1, 2, 3))
        amount = (100, 100, 150)[sku_id - 1]
        print(f"INSERT INTO orders VALUES ({order_id},{user_id},{address_id},NULL,'2025-03-01',{amount}.00,'COMPLETED');")
        print(f"INSERT INTO order_items VALUES ({order_id},{order_id},{sku_id},1,{amount}.00);")


if __name__ == "__main__":
    main()
