#!/usr/bin/env python3
"""
Sample data generator for the e-commerce recommendation system.
Generates realistic user interaction and product data for testing.
"""

import json
import random
import pandas as pd
from datetime import datetime, timedelta
from typing import List, Dict, Any
import numpy as np

# Configuration
NUM_USERS = 1000
NUM_PRODUCTS = 5000
NUM_INTERACTIONS = 50000
OUTPUT_DIR = "data/raw"

# Product categories and subcategories
CATEGORIES = {
    "electronics": ["smartphones", "laptops", "tablets", "headphones", "cameras", "gaming"],
    "clothing": ["mens", "womens", "kids", "shoes", "accessories"],
    "books": ["fiction", "non-fiction", "technical", "educational", "comics"],
    "home": ["furniture", "kitchen", "decor", "garden", "tools"],
    "sports": ["fitness", "outdoor", "team_sports", "water_sports", "cycling"]
}

# Brands for each category
BRANDS = {
    "electronics": ["Apple", "Samsung", "Dell", "HP", "Sony", "LG", "Microsoft", "ASUS"],
    "clothing": ["Nike", "Adidas", "Gap", "Zara", "H&M", "Levi's", "Tommy Hilfiger"],
    "books": ["Penguin", "HarperCollins", "Random House", "Simon & Schuster", "Macmillan"],
    "home": ["IKEA", "Home Depot", "Wayfair", "Amazon Basics", "Target", "Walmart"],
    "sports": ["Nike", "Adidas", "Under Armour", "Puma", "Reebok", "New Balance"]
}

# Device types
DEVICE_TYPES = ["mobile", "desktop", "tablet"]

# Interaction types and their weights
INTERACTION_TYPES = [
    ("view", 1.0, 0.6),
    ("click", 2.0, 0.2),
    ("cart", 3.0, 0.1),
    ("wishlist", 2.5, 0.05),
    ("purchase", 5.0, 0.04),
    ("review", 4.0, 0.01)
]

class DataGenerator:
    """Generate sample data for the recommendation system."""
    
    def __init__(self, num_users: int, num_products: int, num_interactions: int):
        self.num_users = num_users
        self.num_products = num_products
        self.num_interactions = num_interactions
        self.users = []
        self.products = []
        self.interactions = []
    
    def generate_users(self) -> List[Dict[str, Any]]:
        """Generate user profiles."""
        print(f"Generating {self.num_users} users...")
        
        users = []
        for i in range(self.num_users):
            user_id = f"user_{i:06d}"
            
            # Random user preferences
            preferred_categories = random.sample(list(CATEGORIES.keys()), 
                                               random.randint(1, 3))
            price_sensitivity = random.uniform(0.1, 1.0)
            activity_level = random.choice(["low", "medium", "high"])
            
            user = {
                "user_id": user_id,
                "preferred_categories": preferred_categories,
                "price_sensitivity": price_sensitivity,
                "activity_level": activity_level,
                "created_at": (datetime.now() - timedelta(days=random.randint(30, 365))).isoformat()
            }
            users.append(user)
        
        return users
    
    def generate_products(self) -> List[Dict[str, Any]]:
        """Generate product catalog."""
        print(f"Generating {self.num_products} products...")
        
        products = []
        for i in range(self.num_products):
            product_id = f"prod_{i:06d}"
            
            # Random category and subcategory
            category = random.choice(list(CATEGORIES.keys()))
            subcategory = random.choice(CATEGORIES[category])
            brand = random.choice(BRANDS[category])
            
            # Price based on category
            if category == "electronics":
                price = random.uniform(50, 2000)
            elif category == "clothing":
                price = random.uniform(10, 300)
            elif category == "books":
                price = random.uniform(5, 50)
            elif category == "home":
                price = random.uniform(20, 500)
            else:  # sports
                price = random.uniform(15, 400)
            
            # Generate description and features
            description = f"High-quality {subcategory} from {brand}"
            features = self._generate_features(category, subcategory)
            
            product = {
                "product_id": product_id,
                "category": category,
                "subcategory": subcategory,
                "brand": brand,
                "price": round(price, 2),
                "description": description,
                "features": features,
                "created_at": (datetime.now() - timedelta(days=random.randint(1, 730))).isoformat()
            }
            products.append(product)
        
        return products
    
    def _generate_features(self, category: str, subcategory: str) -> str:
        """Generate product features based on category."""
        feature_templates = {
            "electronics": [
                "High-performance processor",
                "Long battery life",
                "Premium materials",
                "Latest technology",
                "Sleek design"
            ],
            "clothing": [
                "Comfortable fit",
                "High-quality fabric",
                "Stylish design",
                "Durable material",
                "Easy care"
            ],
            "books": [
                "Engaging content",
                "Well-written",
                "Educational value",
                "Entertaining",
                "Thought-provoking"
            ],
            "home": [
                "Functional design",
                "Durable construction",
                "Easy assembly",
                "Space-saving",
                "Modern style"
            ],
            "sports": [
                "High-performance",
                "Durable materials",
                "Comfortable fit",
                "Professional quality",
                "Innovative design"
            ]
        }
        
        features = random.sample(feature_templates[category], random.randint(2, 4))
        return ", ".join(features)
    
    def generate_interactions(self, users: List[Dict], products: List[Dict]) -> List[Dict[str, Any]]:
        """Generate user interactions."""
        print(f"Generating {self.num_interactions} interactions...")
        
        interactions = []
        
        for i in range(self.num_interactions):
            # Random user and product
            user = random.choice(users)
            product = random.choice(products)
            
            # Interaction type based on probabilities
            interaction_type, weight, probability = random.choices(
                INTERACTION_TYPES, 
                weights=[p[2] for p in INTERACTION_TYPES]
            )[0]
            
            # Generate timestamp (more recent interactions are more likely)
            days_ago = int(np.random.exponential(scale=30))  # Exponential distribution
            timestamp = datetime.now() - timedelta(days=days_ago)
            
            # Generate rating for certain interaction types
            rating = None
            if interaction_type in ["purchase", "review"]:
                rating = random.uniform(1, 5)
                rating = round(rating, 1)
            
            # Generate session ID
            session_id = f"session_{random.randint(1, 10000):06d}"
            
            # Device type
            device_type = random.choice(DEVICE_TYPES)
            
            interaction = {
                "user_id": user["user_id"],
                "product_id": product["product_id"],
                "interaction_type": interaction_type,
                "rating": rating,
                "timestamp": timestamp.isoformat(),
                "session_id": session_id,
                "device_type": device_type,
                "price": product["price"]
            }
            interactions.append(interaction)
        
        # Sort by timestamp
        interactions.sort(key=lambda x: x["timestamp"])
        
        return interactions
    
    def save_data(self, users: List[Dict], products: List[Dict], interactions: List[Dict]):
        """Save generated data to files."""
        import os
        os.makedirs(OUTPUT_DIR, exist_ok=True)
        
        # Save as CSV for easy loading
        print("Saving data to CSV files...")
        
        # Users
        users_df = pd.DataFrame(users)
        users_df.to_csv(f"{OUTPUT_DIR}/users.csv", index=False)
        
        # Products
        products_df = pd.DataFrame(products)
        products_df.to_csv(f"{OUTPUT_DIR}/products.csv", index=False)
        
        # Interactions
        interactions_df = pd.DataFrame(interactions)
        interactions_df.to_csv(f"{OUTPUT_DIR}/user_interactions.csv", index=False)
        
        # Save as JSON for API examples
        print("Saving sample JSON files...")
        
        # Sample interactions for API testing
        sample_interactions = random.sample(interactions, min(100, len(interactions)))
        with open(f"{OUTPUT_DIR}/sample_interactions.json", "w") as f:
            json.dump(sample_interactions, f, indent=2)
        
        # Sample products
        sample_products = random.sample(products, min(50, len(products)))
        with open(f"{OUTPUT_DIR}/sample_products.json", "w") as f:
            json.dump(sample_products, f, indent=2)
        
        print(f"Data saved to {OUTPUT_DIR}/")
        print(f"Files created:")
        print(f"  - users.csv ({len(users)} users)")
        print(f"  - products.csv ({len(products)} products)")
        print(f"  - user_interactions.csv ({len(interactions)} interactions)")
        print(f"  - sample_interactions.json (100 sample interactions)")
        print(f"  - sample_products.json (50 sample products)")
    
    def generate_statistics(self, users: List[Dict], products: List[Dict], interactions: List[Dict]):
        """Generate and display statistics about the generated data."""
        print("\n" + "="*50)
        print("DATA STATISTICS")
        print("="*50)
        
        # User statistics
        print(f"\nUsers: {len(users)}")
        category_counts = {}
        for user in users:
            for cat in user["preferred_categories"]:
                category_counts[cat] = category_counts.get(cat, 0) + 1
        print("Top user preferred categories:")
        for cat, count in sorted(category_counts.items(), key=lambda x: x[1], reverse=True)[:5]:
            print(f"  {cat}: {count} users")
        
        # Product statistics
        print(f"\nProducts: {len(products)}")
        product_categories = {}
        for product in products:
            cat = product["category"]
            product_categories[cat] = product_categories.get(cat, 0) + 1
        print("Products by category:")
        for cat, count in sorted(product_categories.items(), key=lambda x: x[1], reverse=True):
            print(f"  {cat}: {count} products")
        
        # Interaction statistics
        print(f"\nInteractions: {len(interactions)}")
        interaction_counts = {}
        for interaction in interactions:
            itype = interaction["interaction_type"]
            interaction_counts[itype] = interaction_counts.get(itype, 0) + 1
        print("Interactions by type:")
        for itype, count in sorted(interaction_counts.items(), key=lambda x: x[1], reverse=True):
            print(f"  {itype}: {count} interactions")
        
        # Rating statistics
        ratings = [i["rating"] for i in interactions if i["rating"] is not None]
        if ratings:
            print(f"\nRatings: {len(ratings)} rated interactions")
            print(f"  Average rating: {np.mean(ratings):.2f}")
            print(f"  Rating distribution:")
            for i in range(1, 6):
                count = sum(1 for r in ratings if i <= r < i+1)
                print(f"    {i}-{i+1}: {count} ratings")
        
        # Device statistics
        device_counts = {}
        for interaction in interactions:
            device = interaction["device_type"]
            device_counts[device] = device_counts.get(device, 0) + 1
        print(f"\nDevice types:")
        for device, count in sorted(device_counts.items(), key=lambda x: x[1], reverse=True):
            print(f"  {device}: {count} interactions")
        
        print("\n" + "="*50)


def main():
    """Main function to generate sample data."""
    print("E-Commerce Recommendation System - Sample Data Generator")
    print("="*60)
    
    # Initialize generator
    generator = DataGenerator(NUM_USERS, NUM_PRODUCTS, NUM_INTERACTIONS)
    
    # Generate data
    users = generator.generate_users()
    products = generator.generate_products()
    interactions = generator.generate_interactions(users, products)
    
    # Save data
    generator.save_data(users, products, interactions)
    
    # Generate statistics
    generator.generate_statistics(users, products, interactions)
    
    print("\nSample data generation completed successfully!")
    print("\nNext steps:")
    print("1. Run data preprocessing: python src/preprocessing/data_cleaner.py")
    print("2. Run feature engineering: python src/preprocessing/feature_engineering.py")
    print("3. Start the system: ./scripts/start-all-services.sh")


if __name__ == "__main__":
    main()
