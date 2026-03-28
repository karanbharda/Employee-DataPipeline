import os
import random
from datetime import datetime, timedelta
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker


fake = Faker()
random.seed(42)
np.random.seed(42)
Faker.seed(42)


OUTPUT_PATH = Path(__file__).resolve().parent.parent / "data" / "employees_raw.csv"
NUM_RECORDS = 1200


DEPARTMENTS = [
    "IT", "HR", "Finance", "Operations", "Sales",
    "Marketing", "Analytics", "Legal", "Admin", "Support"
]

JOB_TITLES = {
    "IT": ["Software Engineer", "Data Engineer", "DevOps Engineer", "QA Engineer", "System Administrator"],
    "HR": ["HR Executive", "HR Manager", "Recruiter", "Talent Specialist"],
    "Finance": ["Financial Analyst", "Accountant", "Finance Manager", "Payroll Specialist"],
    "Operations": ["Operations Analyst", "Operations Manager", "Process Coordinator"],
    "Sales": ["Sales Executive", "Account Manager", "Business Development Associate"],
    "Marketing": ["Marketing Executive", "SEO Specialist", "Content Strategist", "Brand Manager"],
    "Analytics": ["Data Analyst", "BI Analyst", "Reporting Analyst"],
    "Legal": ["Legal Associate", "Compliance Analyst"],
    "Admin": ["Admin Executive", "Office Coordinator"],
    "Support": ["Support Engineer", "Customer Success Associate", "Helpdesk Specialist"]
}

STATUS_VALUES = ["Active", "Inactive", "On Leave", "Terminated"]
CITIES_STATES = [
    ("New York", "NY"),
    ("Los Angeles", "CA"),
    ("Chicago", "IL"),
    ("Houston", "TX"),
    ("Phoenix", "AZ"),
    ("Seattle", "WA"),
    ("Austin", "TX"),
    ("Boston", "MA"),
    ("Atlanta", "GA"),
    ("Denver", "CO")
]


def proper_email(first_name, last_name, employee_id):
    domains = ["company.com", "corp.com", "business.org"]
    pattern = random.choice([
        f"{first_name}.{last_name}",
        f"{first_name}{last_name}",
        f"{first_name[0]}{last_name}",
        f"{first_name}.{last_name}{employee_id}"
    ])
    return f"{pattern.lower()}@{random.choice(domains)}"


def random_hire_date():
    start_date = datetime(2012, 1, 1)
    end_date = datetime(2025, 3, 1)
    delta_days = (end_date - start_date).days
    return start_date + timedelta(days=random.randint(0, delta_days))


def random_birth_date():
    start_date = datetime(1965, 1, 1)
    end_date = datetime(2003, 12, 31)
    delta_days = (end_date - start_date).days
    return start_date + timedelta(days=random.randint(0, delta_days))


def salary_for_department(department):
    bands = {
        "IT": (55000, 130000),
        "HR": (40000, 90000),
        "Finance": (50000, 120000),
        "Operations": (45000, 95000),
        "Sales": (35000, 110000),
        "Marketing": (40000, 100000),
        "Analytics": (50000, 115000),
        "Legal": (60000, 140000),
        "Admin": (30000, 70000),
        "Support": (32000, 80000)
    }
    low, high = bands[department]
    return random.randint(low, high)


def generate_base_data(n):
    records = []

    for i in range(n):
        employee_id = 1001 + i

        first_name = fake.first_name()
        last_name = fake.last_name()

        department = random.choice(DEPARTMENTS)
        job_title = random.choice(JOB_TITLES[department])

        city, state = random.choice(CITIES_STATES)

        hire_date = random_hire_date()
        birth_date = random_birth_date()
        salary = salary_for_department(department)

        manager_id = random.choice([None] + list(range(2001, 2021)))

        email = proper_email(first_name, last_name, employee_id)

        row = {
            "employee_id": employee_id,
            "first_name": first_name,
            "last_name": last_name,
            "email": email,
            "hire_date": hire_date.strftime("%Y-%m-%d"),
            "job_title": job_title,
            "department": department,
            "salary": salary,
            "manager_id": manager_id,
            "address": fake.street_address(),
            "city": city,
            "state": state,
            "zip_code": fake.postcode(),
            "birth_date": birth_date.strftime("%Y-%m-%d"),
            "status": random.choice(STATUS_VALUES)
        }

        records.append(row)

    return pd.DataFrame(records)


def inject_data_quality_issues(df):
    df = df.copy()

    n = len(df)

    # ----------------------------
    # 1. Missing values
    # ----------------------------
    missing_first = np.random.choice(df.index, size=int(n * 0.03), replace=False)
    missing_last = np.random.choice(df.index, size=int(n * 0.02), replace=False)
    missing_address = np.random.choice(df.index, size=int(n * 0.05), replace=False)
    missing_manager = np.random.choice(df.index, size=int(n * 0.08), replace=False)

    df.loc[missing_first, "first_name"] = None
    df.loc[missing_last, "last_name"] = None
    df.loc[missing_address, "address"] = None
    df.loc[missing_manager, "manager_id"] = None

    # ----------------------------
    # 2. Duplicate employee IDs
    # ----------------------------
    duplicate_rows = df.sample(25, random_state=42).copy()
    duplicate_rows["employee_id"] = df.sample(25, random_state=99)["employee_id"].values
    df = pd.concat([df, duplicate_rows], ignore_index=True)

    # ----------------------------
    # 3. Invalid / messy emails
    # ----------------------------
    invalid_email_idx = np.random.choice(df.index, size=40, replace=False)
    invalid_email_samples = [
        "invalid_email",
        "user@company",
        "employee.com",
        "john@.com",
        "noatsymbol.com",
        "bad_email@company,com"
    ]
    df.loc[invalid_email_idx, "email"] = np.random.choice(invalid_email_samples, size=len(invalid_email_idx))

    # Some uppercase / mixed-case emails
    mixed_case_email_idx = np.random.choice(df.index, size=60, replace=False)
    df.loc[mixed_case_email_idx, "email"] = df.loc[mixed_case_email_idx, "email"].astype(str).str.upper()

    # ----------------------------
    # 4. Future hire dates
    # ----------------------------
    future_hire_idx = np.random.choice(df.index, size=20, replace=False)
    future_dates = [
        "2027-01-15", "2028-03-01", "2030-07-10", "2026-12-31"
    ]
    df.loc[future_hire_idx, "hire_date"] = np.random.choice(future_dates, size=len(future_hire_idx))

    # ----------------------------
    # 5. Salary formatting issues
    # ----------------------------
    salary_currency_idx = np.random.choice(df.index, size=int(len(df) * 0.35), replace=False)
    salary_comma_idx = np.random.choice(df.index, size=int(len(df) * 0.25), replace=False)
    salary_space_idx = np.random.choice(df.index, size=int(len(df) * 0.10), replace=False)

    df.loc[salary_currency_idx, "salary"] = df.loc[salary_currency_idx, "salary"].apply(lambda x: f"${x}")
    df.loc[salary_comma_idx, "salary"] = df.loc[salary_comma_idx, "salary"].apply(lambda x: f"{int(str(x).replace('$','')):,}")
    df.loc[salary_space_idx, "salary"] = df.loc[salary_space_idx, "salary"].apply(lambda x: f" {x} ")

    # ----------------------------
    # 6. Mixed case in categorical columns
    # ----------------------------
    mixed_dept_idx = np.random.choice(df.index, size=80, replace=False)
    mixed_status_idx = np.random.choice(df.index, size=50, replace=False)

    df.loc[mixed_dept_idx, "department"] = df.loc[mixed_dept_idx, "department"].apply(
        lambda x: random.choice([str(x).upper(), str(x).lower(), str(x).title()])
    )

    df.loc[mixed_status_idx, "status"] = df.loc[mixed_status_idx, "status"].apply(
        lambda x: random.choice([str(x).upper(), str(x).lower(), str(x).title()])
    )

    # ----------------------------
    # 7. Name formatting issues
    # ----------------------------
    mixed_name_idx = np.random.choice(df.index, size=100, replace=False)

    def mess_name(name):
        if pd.isna(name):
            return name
        return random.choice([
            str(name).upper(),
            str(name).lower(),
            str(name).title(),
            f" {name} "
        ])

    df.loc[mixed_name_idx, "first_name"] = df.loc[mixed_name_idx, "first_name"].apply(mess_name)
    df.loc[mixed_name_idx, "last_name"] = df.loc[mixed_name_idx, "last_name"].apply(mess_name)

    # ----------------------------
    # 8. Zip code issues
    # ----------------------------
    bad_zip_idx = np.random.choice(df.index, size=30, replace=False)
    bad_zips = ["ABC123", "12", "999999999999", "", None]
    df.loc[bad_zip_idx, "zip_code"] = np.random.choice(bad_zips, size=len(bad_zip_idx))

    # ----------------------------
    # 9. Some blank non-critical fields
    # ----------------------------
    blank_job_idx = np.random.choice(df.index, size=20, replace=False)
    blank_city_idx = np.random.choice(df.index, size=15, replace=False)

    df.loc[blank_job_idx, "job_title"] = ""
    df.loc[blank_city_idx, "city"] = ""

    return df


def main():
    print("Generating employee dataset...")
    df = generate_base_data(NUM_RECORDS)

    print("Injecting data quality issues...")
    dirty_df = inject_data_quality_issues(df)

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    dirty_df.to_csv(OUTPUT_PATH, index=False)

    print(f"Done. File saved to: {OUTPUT_PATH}")
    print(f"Total rows written: {len(dirty_df)}")
    print("\nPreview:")
    print(dirty_df.head(10))


if __name__ == "__main__":
    main()