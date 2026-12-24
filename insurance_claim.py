
# Insurance Claims Processing System

claims = [
    {
        "claim_id": "CL101",
        "policy_id": "POL1001",
        "customer_name": "Ravi Kumar",
        "claim_amount": 25000,
        "status": "Approved"
    },
    {
        "claim_id": "CL102",
        "policy_id": "POL1002",
        "customer_name": "Priya Sharma",
        "claim_amount": 40000,
        "status": "Pending"
    },
    {
        "claim_id": "CL103",
        "policy_id": "POL1003",
        "customer_name": "Arjun Reddy",
        "claim_amount": 15000,
        "status": "Rejected"
    },
    {
        "claim_id": "CL104",
        "policy_id": "POL1004",
        "customer_name": "Sneha Rao",
        "claim_amount": 30000,
        "status": "Approved"
    },
    {
        "claim_id": "CL105",
        "policy_id": "POL1005",
        "customer_name": "Kiran Kumar",
        "claim_amount": 50000,
        "status": "Pending"
    }
]

# Initialize summary variables
approved_count = 0
pending_count = 0
rejected_count = 0
total_approved_amount = 0

print("========== INSURANCE CLAIMS REPORT ==========")

# Display claim details and calculate summary
for claim in claims:

    print("\nClaim ID:", claim["claim_id"])
    print("Policy ID:", claim["policy_id"])
    print("Customer Name:", claim["customer_name"])
    print("Claim Amount:", claim["claim_amount"])
    print("Status:", claim["status"])

    if claim["status"] == "Approved":
        approved_count += 1
        total_approved_amount += claim["claim_amount"]

    elif claim["status"] == "Pending":
        pending_count += 1

    elif claim["status"] == "Rejected":
        rejected_count += 1

# Final claims summary
print("\n========== CLAIMS SUMMARY ==========")

print("Total Claims:", len(claims))
print("Approved Claims:", approved_count)
print("Pending Claims:", pending_count)
print("Rejected Claims:", rejected_count)
print("Total Approved Claim Amount:", total_approved_amount)

print("====================================")
