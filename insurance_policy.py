
# Insurance Policy Management System

policies = [
    {
        "policy_id": 1001,
        "customer_name": "Ravi Kumar",
        "policy_type": "Health",
        "premium": 15000,
        "status": "Active"
    },
    {
        "policy_id": 1002,
        "customer_name": "Priya Sharma",
        "policy_type": "Life",
        "premium": 25000,
        "status": "Active"
    },
    {
        "policy_id": 1003,
        "customer_name": "Arjun Reddy",
        "policy_type": "Vehicle",
        "premium": 12000,
        "status": "Expired"
    }
]

print("===== Insurance Policy Report =====")

total_premium = 0
active_policies = 0

for policy in policies:
    print("\nPolicy ID:", policy["policy_id"])
    print("Customer:", policy["customer_name"])
    print("Policy Type:", policy["policy_type"])
    print("Premium:", policy["premium"])
    print("Status:", policy["status"])

    if policy["status"] == "Active":
        total_premium += policy["premium"]
        active_policies += 1

print("\n===== Summary =====")
print("Total Policies:", len(policies))
print("Active Policies:", active_policies)
print("Total Active Premium:", total_premium)
print("==============================")
print("GitHub Pull Request Practice - Bhanu")
