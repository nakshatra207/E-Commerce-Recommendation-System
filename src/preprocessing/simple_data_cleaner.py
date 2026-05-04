"""
Simple data preprocessing module for demonstration without Spark.
Uses pandas for basic data cleaning and transformation.
"""

import pandas as pd
import numpy as np
import json
import os
from typing import Dict, List, Optional
import logging
from datetime import datetime, timedelta

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class SimpleDataCleaner:
    """Simple data cleaner using pandas for demonstration."""
    
    def __init__(self):
        self.data_dir = "data"
        
    def clean_user_interactions(self, input_path: str, output_path: str) -> None:
        """Clean and preprocess user interaction data using pandas."""
        logger.info(f"Cleaning user interactions from {input_path}")
        
        # Load data
        try:
            df = pd.read_csv(input_path)
            logger.info(f"Loaded {len(df)} interactions")
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return
        
        # Data cleaning
        logger.info("Applying data cleaning transformations...")
        
        # 1. Remove duplicates
        initial_count = len(df)
        df = df.drop_duplicates(['user_id', 'product_id', 'timestamp', 'interaction_type'])
        logger.info(f"Removed {initial_count - len(df)} duplicate interactions")
        
        # 2. Handle missing values
        df['rating'] = df['rating'].fillna(df['rating'].median())
        df['device_type'] = df['device_type'].fillna('unknown')
        df['session_id'] = df['session_id'].fillna('no_session')
        
        # 3. Filter invalid data
        df = df[df['rating'].between(1, 5) | df['rating'].isna()]
        df = df[df['price'] > 0]
        
        # 4. Add derived features
        df['timestamp'] = pd.to_datetime(df['timestamp'])
        df['hour'] = df['timestamp'].dt.hour
        df['day_of_week'] = df['timestamp'].dt.dayofweek
        df['is_weekend'] = df['day_of_week'].isin([5, 6]).astype(int)
        
        # 5. Add interaction weights
        interaction_weights = {
            'view': 1.0,
            'click': 2.0,
            'cart': 3.0,
            'wishlist': 2.5,
            'purchase': 5.0,
            'review': 4.0,
            'rating': 3.5
        }
        df['interaction_weight'] = df['interaction_type'].map(interaction_weights).fillna(1.0)
        
        # 6. Add normalized rating
        df['normalized_rating'] = df['rating'] / 5.0
        
        # Save cleaned data
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        df.to_csv(output_path.replace('.parquet', '.csv'), index=False)
        
        # Also save as JSON for API usage
        df.to_json(
            output_path.replace('.parquet', '.json'),
            orient='records',
            indent=2,
            date_format='iso'
        )
        
        logger.info(f"Saved cleaned data to {output_path}")
        self._print_interaction_stats(df)
    
    def clean_product_data(self, input_path: str, output_path: str) -> None:
        """Clean and preprocess product data using pandas."""
        logger.info(f"Cleaning product data from {input_path}")
        
        # Load data
        try:
            df = pd.read_csv(input_path)
            logger.info(f"Loaded {len(df)} products")
        except Exception as e:
            logger.error(f"Error loading product data: {e}")
            return
        
        # Data cleaning
        logger.info("Applying product data cleaning transformations...")
        
        # 1. Remove duplicates
        initial_count = len(df)
        df = df.drop_duplicates(['product_id'])
        logger.info(f"Removed {initial_count - len(df)} duplicate products")
        
        # 2. Handle missing values
        df['subcategory'] = df['subcategory'].fillna('unknown')
        df['brand'] = df['brand'].fillna('unknown')
        df['description'] = df['description'].fillna('No description available')
        df['features'] = df['features'].fillna('No features listed')
        
        # 3. Fill missing prices with median for each category
        median_prices = df.groupby('category')['price'].median()
        df['price'] = df.apply(lambda row: median_prices[row['category']] if pd.isna(row['price']) else row['price'], axis=1)
        
        # 4. Standardize text fields
        text_columns = ['category', 'subcategory', 'brand', 'description', 'features']
        for col in text_columns:
            df[col] = df[col].str.lower().str.strip()
        
        # 5. Add price categories
        price_quantiles = df['price'].quantile([0.25, 0.5, 0.75])
        def get_price_category(price):
            if price <= price_quantiles[0.25]:
                return 'low'
            elif price <= price_quantiles[0.5]:
                return 'medium'
            elif price <= price_quantiles[0.75]:
                return 'high'
            else:
                return 'premium'
        
        df['price_category'] = df['price'].apply(get_price_category)
        
        # 6. Add text length features
        df['description_length'] = df['description'].str.len()
        df['features_length'] = df['features'].str.len()
        
        # Save cleaned data
        os.makedirs(os.path.dirname(output_path), exist_ok=True)
        df.to_csv(output_path.replace('.parquet', '.csv'), index=False)
        
        # Also save as JSON for API usage
        df.to_json(output_path.replace('.parquet', '.json'), orient='records', indent=2)
        
        logger.info(f"Saved cleaned product data to {output_path}")
        self._print_product_stats(df)
    
    def _print_interaction_stats(self, df: pd.DataFrame) -> None:
        """Print statistics about cleaned interaction data."""
        logger.info("=== Interaction Data Statistics ===")
        logger.info(f"Total interactions: {len(df):,}")
        
        interaction_counts = df['interaction_type'].value_counts()
        logger.info("Interaction types:")
        for interaction_type, count in interaction_counts.items():
            logger.info(f"  {interaction_type}: {count:,}")
        
        user_count = df['user_id'].nunique()
        product_count = df['product_id'].nunique()
        logger.info(f"Unique users: {user_count:,}")
        logger.info(f"Unique products: {product_count:,}")
    
    def _print_product_stats(self, df: pd.DataFrame) -> None:
        """Print statistics about cleaned product data."""
        logger.info("=== Product Data Statistics ===")
        logger.info(f"Total products: {len(df):,}")
        
        category_counts = df['category'].value_counts().head(10)
        logger.info("Top categories:")
        for category, count in category_counts.items():
            logger.info(f"  {category}: {count:,}")
        
        logger.info(f"Price statistics:")
        logger.info(f"  Average: ${df['price'].mean():.2f}")
        logger.info(f"  Median: ${df['price'].median():.2f}")
        logger.info(f"  Range: ${df['price'].min():.2f} - ${df['price'].max():.2f}")


def main():
    """Main function to run simple data cleaning."""
    cleaner = SimpleDataCleaner()
    
    # Clean user interactions
    cleaner.clean_user_interactions(
        "data/raw/user_interactions.csv",
        "data/processed/user_interactions.parquet"
    )
    
    # Clean product data
    cleaner.clean_product_data(
        "data/raw/products.csv",
        "data/processed/products.parquet"
    )
    
    logger.info("Simple data cleaning completed!")


if __name__ == "__main__":
    main()
