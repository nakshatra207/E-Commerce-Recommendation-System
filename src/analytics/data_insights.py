"""
Data Insights Generator - Automatic CSV Analysis and Insights
Upload any CSV file and get comprehensive data analysis and insights.
"""

import pandas as pd
import numpy as np
from typing import Dict, List, Any, Optional, Tuple
import json
import logging
from datetime import datetime
import io
import base64
import matplotlib.pyplot as plt
import seaborn as sns
from scipy import stats
import warnings
warnings.filterwarnings('ignore')

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class DataInsightsGenerator:
    """Generate comprehensive insights from uploaded CSV datasets."""
    
    def __init__(self):
        self.insights = {}
        self.df = None
        self.file_info = {}
    
    def _convert_numpy_types(self, obj):
        """Convert numpy types to Python native types for JSON serialization."""
        import numpy as np
        if isinstance(obj, dict):
            return {k: self._convert_numpy_types(v) for k, v in obj.items()}
        elif isinstance(obj, list):
            return [self._convert_numpy_types(item) for item in obj]
        elif isinstance(obj, (np.integer, np.int64, np.int32)):
            return int(obj)
        elif isinstance(obj, (np.floating, np.float64, np.float32)):
            return float(obj)
        elif isinstance(obj, np.ndarray):
            return obj.tolist()
        elif isinstance(obj, pd.DataFrame):
            return obj.to_dict('records')
        elif isinstance(obj, pd.Series):
            return obj.to_dict()
        else:
            return obj
    
    def analyze_csv(self, file_content: str, filename: str) -> Dict[str, Any]:
        """
        Analyze uploaded CSV file and generate comprehensive insights.
        
        Args:
            file_content: Base64 encoded CSV content
            filename: Original filename
            
        Returns:
            Dictionary containing all insights and analysis
        """
        try:
            # Decode and load CSV
            self.df = self._load_csv_from_content(file_content)
            self._try_parse_datetime_columns()
            self.file_info = {
                "filename": filename,
                "upload_time": datetime.now().isoformat(),
                "file_size": len(file_content)
            }
            
            # Generate insights
            insights = {
                "file_info": self.file_info,
                "dataset_overview": self._get_dataset_overview(),
                "column_analysis": self._analyze_columns(),
                "statistical_summary": self._get_statistical_summary(),
                "data_quality": self._assess_data_quality(),
                "correlations": self._find_correlations(),
                "patterns": self._identify_patterns(),
                "business_insights": self._generate_business_insights(),
                "recommendations": self._generate_recommendations(),
                "visualizations": self._generate_visualizations()
            }
            
            # Convert numpy types to Python native types for JSON serialization
            insights = self._convert_numpy_types(insights)
            
            logger.info(f"Generated insights for {filename}")
            return insights
            
        except Exception as e:
            logger.error(f"Error analyzing CSV: {e}")
            return {"error": str(e)}
    
    def _load_csv_from_content(self, file_content: str) -> pd.DataFrame:
        """Load CSV from base64 encoded content or plain CSV content."""
        try:
            # Try to decode base64 content
            try:
                decoded_content = base64.b64decode(file_content)
            except Exception:
                # If base64 decoding fails, assume it's already plain CSV content
                decoded_content = file_content.encode('utf-8') if isinstance(file_content, str) else file_content
            
            # Try different encodings
            for encoding in ['utf-8', 'latin-1', 'cp1252']:
                try:
                    csv_content = decoded_content.decode(encoding)
                    # Use pandas to read CSV with automatic delimiter detection
                    self.df = pd.read_csv(io.StringIO(csv_content))
                    break
                except UnicodeDecodeError:
                    continue
            else:
                raise ValueError("Could not decode file with any encoding")
            
            return self.df
            
        except Exception as e:
            raise ValueError(f"Error loading CSV: {e}")
    
    def _get_dataset_overview(self) -> Dict[str, Any]:
        """Get basic dataset overview."""
        return {
            "shape": {
                "rows": len(self.df),
                "columns": len(self.df.columns)
            },
            "memory_usage": f"{self.df.memory_usage(deep=True).sum() / 1024 / 1024:.2f} MB",
            "column_names": list(self.df.columns),
            "data_types": {str(k): str(v) for k, v in self.df.dtypes.to_dict().items()},
            "duplicate_rows": self.df.duplicated().sum(),
            "sample_data": self.df.head().to_dict('records')
        }

    def _try_parse_datetime_columns(self) -> None:
        """Try converting likely date/time columns to datetime."""
        candidate_columns = [
            c for c in self.df.columns
            if any(token in c.lower() for token in ["date", "time", "timestamp", "created", "updated"])
        ]
        for col in candidate_columns:
            try:
                converted = pd.to_datetime(self.df[col], errors="coerce")
                if converted.notna().sum() > max(10, int(0.2 * len(self.df))):
                    self.df[col] = converted
            except Exception:
                continue
    
    def _analyze_columns(self) -> Dict[str, Any]:
        """Analyze each column individually."""
        column_analysis = {}
        
        for col in self.df.columns:
            col_info = {
                "data_type": str(self.df[col].dtype),
                "non_null_count": self.df[col].count(),
                "null_count": self.df[col].isnull().sum(),
                "null_percentage": (self.df[col].isnull().sum() / len(self.df)) * 100
            }
            
            # Numeric columns
            if pd.api.types.is_numeric_dtype(self.df[col]):
                col_info.update({
                    "min": float(self.df[col].min()),
                    "max": float(self.df[col].max()),
                    "mean": float(self.df[col].mean()),
                    "median": float(self.df[col].median()),
                    "std": float(self.df[col].std()),
                    "skewness": float(self.df[col].skew()),
                    "kurtosis": float(self.df[col].kurtosis()),
                    "unique_values": int(self.df[col].nunique()),
                    "outliers": self._detect_outliers(self.df[col])
                })
            
            # Categorical columns
            elif pd.api.types.is_object_dtype(self.df[col]):
                value_counts = self.df[col].value_counts()
                col_info.update({
                    "unique_values": int(self.df[col].nunique()),
                    "most_frequent": str(value_counts.index[0]) if len(value_counts) > 0 else None,
                    "least_frequent": str(value_counts.index[-1]) if len(value_counts) > 0 else None,
                    "frequency_distribution": value_counts.head(10).to_dict(),
                    "average_length": self.df[col].astype(str).str.len().mean()
                })
            
            # Datetime columns
            elif pd.api.types.is_datetime64_any_dtype(self.df[col]):
                col_info.update({
                    "min_date": str(self.df[col].min()),
                    "max_date": str(self.df[col].max()),
                    "date_range_days": (self.df[col].max() - self.df[col].min()).days,
                    "unique_dates": int(self.df[col].nunique())
                })
            
            column_analysis[col] = col_info
        
        return column_analysis
    
    def _detect_outliers(self, series: pd.Series) -> Dict[str, Any]:
        """Detect outliers using IQR method."""
        Q1 = series.quantile(0.25)
        Q3 = series.quantile(0.75)
        IQR = Q3 - Q1
        
        lower_bound = Q1 - 1.5 * IQR
        upper_bound = Q3 + 1.5 * IQR
        
        outliers = series[(series < lower_bound) | (series > upper_bound)]
        
        return {
            "count": len(outliers),
            "percentage": (len(outliers) / len(series)) * 100,
            "lower_bound": float(lower_bound),
            "upper_bound": float(upper_bound),
            "outlier_values": outliers.tolist()[:10]  # First 10 outliers
        }
    
    def _get_statistical_summary(self) -> Dict[str, Any]:
        """Get comprehensive statistical summary."""
        summary = {
            "descriptive_stats": {},
            "distribution_analysis": {},
            "hypothesis_tests": {}
        }
        
        # Descriptive statistics for numeric columns
        numeric_cols = self.df.select_dtypes(include=[np.number]).columns
        if len(numeric_cols) > 0:
            summary["descriptive_stats"] = self.df[numeric_cols].describe().to_dict()
        
        # Distribution analysis
        for col in numeric_cols:
            if self.df[col].nunique() > 1:  # Skip constant columns
                # Test for normality
                if len(self.df[col]) >= 8:  # Shapiro-Wilk requires at least 8 samples
                    try:
                        stat, p_value = stats.shapiro(self.df[col].sample(min(5000, len(self.df[col]))))
                        summary["distribution_analysis"][col] = {
                            "normality_test": "Shapiro-Wilk",
                            "statistic": float(stat),
                            "p_value": float(p_value),
                            "is_normal": p_value > 0.05
                        }
                    except:
                        summary["distribution_analysis"][col] = {
                            "normality_test": "Failed",
                            "reason": "Insufficient data or computation error"
                        }
        
        return summary
    
    def _assess_data_quality(self) -> Dict[str, Any]:
        """Assess overall data quality."""
        quality_score = 100
        issues = []
        
        # Check for missing values
        missing_percentage = (self.df.isnull().sum().sum() / (len(self.df) * len(self.df.columns))) * 100
        if missing_percentage > 5:
            quality_score -= missing_percentage
            issues.append(f"High missing data: {missing_percentage:.1f}%")
        
        # Check for duplicates
        duplicate_percentage = (self.df.duplicated().sum() / len(self.df)) * 100
        if duplicate_percentage > 1:
            quality_score -= duplicate_percentage * 2
            issues.append(f"High duplicate data: {duplicate_percentage:.1f}%")
        
        # Check for outliers
        numeric_cols = self.df.select_dtypes(include=[np.number]).columns
        total_outliers = 0
        for col in numeric_cols:
            outliers = self._detect_outliers(self.df[col])["count"]
            total_outliers += outliers
        
        if total_outliers > 0:
            outlier_percentage = (total_outliers / (len(self.df) * len(numeric_cols))) * 100
            if outlier_percentage > 5:
                quality_score -= outlier_percentage
                issues.append(f"High outlier count: {total_outliers}")
        
        # Check data consistency
        consistency_issues = self._check_data_consistency()
        issues.extend(consistency_issues)
        
        return {
            "overall_score": max(0, quality_score),
            "grade": self._get_quality_grade(quality_score),
            "issues": issues,
            "missing_data_percentage": missing_percentage,
            "duplicate_data_percentage": duplicate_percentage,
            "outlier_count": total_outliers,
            "recommendations": self._get_quality_recommendations(missing_percentage, duplicate_percentage, total_outliers)
        }
    
    def _check_data_consistency(self) -> List[str]:
        """Check for data consistency issues."""
        issues = []
        
        # Check for inconsistent categorical data
        for col in self.df.select_dtypes(include=['object']).columns:
            unique_values = self.df[col].dropna().unique()
            # Check for potential case inconsistencies
            if len(unique_values) > 1:
                lower_values = [str(val).lower() for val in unique_values]
                if len(set(lower_values)) < len(set(unique_values)):
                    issues.append(f"Case inconsistency in column: {col}")
        
        return issues
    
    def _get_quality_grade(self, score: float) -> str:
        """Get quality grade based on score."""
        if score >= 90:
            return "A (Excellent)"
        elif score >= 80:
            return "B (Good)"
        elif score >= 70:
            return "C (Fair)"
        elif score >= 60:
            return "D (Poor)"
        else:
            return "F (Very Poor)"
    
    def _get_quality_recommendations(self, missing_pct: float, duplicate_pct: float, outlier_count: int) -> List[str]:
        """Get data quality improvement recommendations."""
        recommendations = []
        
        if missing_pct > 5:
            recommendations.append("Consider imputation strategies for missing values")
        
        if duplicate_pct > 1:
            recommendations.append("Remove or investigate duplicate records")
        
        if outlier_count > 0:
            recommendations.append("Investigate and handle outliers appropriately")
        
        if len(recommendations) == 0:
            recommendations.append("Data quality is good - no major issues detected")
        
        return recommendations
    
    def _find_correlations(self) -> Dict[str, Any]:
        """Find correlations between variables."""
        correlations = {}
        
        # Numeric correlations
        numeric_cols = self.df.select_dtypes(include=[np.number]).columns
        if len(numeric_cols) > 1:
            correlation_matrix = self.df[numeric_cols].corr()
            
            # Find strong correlations
            strong_correlations = []
            for i in range(len(correlation_matrix.columns)):
                for j in range(i+1, len(correlation_matrix.columns)):
                    corr_val = correlation_matrix.iloc[i, j]
                    if abs(corr_val) > 0.7:  # Strong correlation threshold
                        strong_correlations.append({
                            "variable1": correlation_matrix.columns[i],
                            "variable2": correlation_matrix.columns[j],
                            "correlation": float(corr_val),
                            "strength": "Strong Positive" if corr_val > 0.7 else "Strong Negative"
                        })
            
            correlations["numeric_correlations"] = {
                "correlation_matrix": {str(k): {str(k2): float(v2) for k2, v2 in v.items()} for k, v in correlation_matrix.to_dict().items()},
                "strong_correlations": strong_correlations
            }
        
        return correlations
    
    def _identify_patterns(self) -> Dict[str, Any]:
        """Identify interesting patterns in the data."""
        patterns = {
            "trends": {},
            "seasonality": {},
            "anomalies": {},
            "clusters": {}
        }
        
        # Look for trends in datetime columns
        datetime_cols = self.df.select_dtypes(include=['datetime64']).columns
        for col in datetime_cols:
            if len(self.df[col].unique()) > 1:
                # Simple trend analysis
                sorted_data = self.df.sort_values(col)
                if len(sorted_data) > 10:
                    patterns["trends"][col] = {
                        "start_date": str(sorted_data[col].min()),
                        "end_date": str(sorted_data[col].max()),
                        "data_points": len(sorted_data),
                        "trend_detected": True  # Simplified - could implement actual trend detection
                    }
        
        # Look for patterns in categorical data
        categorical_cols = self.df.select_dtypes(include=['object']).columns
        for col in categorical_cols:
            value_counts = self.df[col].value_counts()
            if len(value_counts) > 1:
                # Check for Pareto principle (80/20 rule)
                top_20_pct = int(len(value_counts) * 0.2)
                if top_20_pct > 0:
                    top_20_contribution = value_counts.head(top_20_pct).sum() / value_counts.sum()
                    if top_20_contribution > 0.8:
                        patterns["clusters"][col] = {
                            "pareto_principle": True,
                            "top_20_contribution": f"{top_20_contribution:.1%}",
                            "top_categories": value_counts.head(5).to_dict()
                        }
        
        return patterns
    
    def _generate_recommendations(self) -> List[str]:
        """Generate data-driven recommendations."""
        recommendations = []
        
        # Based on data quality
        quality = self._assess_data_quality()
        if quality["overall_score"] < 80:
            recommendations.append("Improve data quality before advanced analysis")
        
        # Based on correlations
        correlations = self._find_correlations()
        if "numeric_correlations" in correlations and correlations["numeric_correlations"]["strong_correlations"]:
            recommendations.append("Investigate strong correlations for feature engineering")
        
        # Based on patterns
        patterns = self._identify_patterns()
        if patterns["trends"]:
            recommendations.append("Consider time-series analysis for trending data")
        
        if patterns["clusters"]:
            recommendations.append("Explore segmentation analysis for categorical patterns")
        
        # General recommendations
        if len(self.df) > 10000:
            recommendations.append("Consider sampling for faster analysis on large datasets")
        
        if len(self.df.columns) > 50:
            recommendations.append("Consider dimensionality reduction techniques")
        
        if len(recommendations) == 0:
            recommendations.append("Dataset appears well-structured - ready for advanced analysis")
        
        return recommendations

    def _generate_business_insights(self) -> Dict[str, Any]:
        """Generate ecommerce-friendly business insights when columns exist."""
        insights = {
            "total_revenue": None,
            "avg_order_value": None,
            "top_categories": [],
            "top_regions": [],
            "purchase_status_mix": {},
        }

        # Revenue metrics
        amount_col = next((c for c in self.df.columns if c.lower() in {"amount", "revenue", "price"}), None)
        if amount_col:
            series = pd.to_numeric(self.df[amount_col], errors="coerce").dropna()
            if len(series) > 0:
                insights["total_revenue"] = float(series.sum())
                insights["avg_order_value"] = float(series.mean())

        # Category metrics
        category_col = next((c for c in self.df.columns if "category" in c.lower()), None)
        if category_col:
            top = self.df[category_col].astype(str).value_counts().head(10)
            insights["top_categories"] = [{"name": k, "count": int(v)} for k, v in top.items()]

        # Region metrics
        region_col = next(
            (c for c in self.df.columns if c.lower() in {"ship-state", "state", "region", "ship-country"}),
            None
        )
        if region_col:
            top = self.df[region_col].astype(str).value_counts().head(10)
            insights["top_regions"] = [{"name": k, "count": int(v)} for k, v in top.items()]

        # Status mix
        status_col = next((c for c in self.df.columns if "status" in c.lower()), None)
        if status_col:
            status_mix = self.df[status_col].astype(str).value_counts().head(10)
            insights["purchase_status_mix"] = {str(k): int(v) for k, v in status_mix.items()}

        return insights
    
    def _generate_visualizations(self) -> Dict[str, str]:
        """Generate visualization data (as base64 strings)."""
        visualizations = {}
        
        try:
            # Set matplotlib to use Agg backend
            plt.switch_backend('Agg')
            
            # Distribution plot for first numeric column
            numeric_cols = self.df.select_dtypes(include=[np.number]).columns
            if len(numeric_cols) > 0:
                col = numeric_cols[0]
                plt.figure(figsize=(10, 6))
                sns.histplot(self.df[col].dropna(), bins=30, kde=True)
                plt.title(f'Distribution of {col}')
                plt.xlabel(col)
                plt.ylabel('Frequency')
                
                # Save to base64
                buffer = io.BytesIO()
                plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                buffer.seek(0)
                visualizations["distribution"] = base64.b64encode(buffer.getvalue()).decode()
                plt.close()

            # Box plot for first numeric column
            if len(numeric_cols) > 0:
                col = numeric_cols[0]
                plt.figure(figsize=(10, 4))
                sns.boxplot(x=self.df[col].dropna())
                plt.title(f'Box Plot of {col}')
                plt.xlabel(col)
                buffer = io.BytesIO()
                plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                buffer.seek(0)
                visualizations["box_plot"] = base64.b64encode(buffer.getvalue()).decode()
                plt.close()
            
            # Correlation heatmap
            if len(numeric_cols) > 1:
                plt.figure(figsize=(12, 8))
                correlation_matrix = self.df[numeric_cols].corr()
                sns.heatmap(correlation_matrix, annot=True, cmap='coolwarm', center=0)
                plt.title('Correlation Heatmap')
                
                buffer = io.BytesIO()
                plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                buffer.seek(0)
                visualizations["correlation_heatmap"] = base64.b64encode(buffer.getvalue()).decode()
                plt.close()
            
            # Bar chart for first categorical column
            categorical_cols = self.df.select_dtypes(include=['object']).columns
            if len(categorical_cols) > 0:
                col = categorical_cols[0]
                value_counts = self.df[col].value_counts().head(10)
                
                plt.figure(figsize=(10, 6))
                value_counts.plot(kind='bar')
                plt.title(f'Top 10 Values in {col}')
                plt.xlabel(col)
                plt.ylabel('Count')
                plt.xticks(rotation=45)
                
                buffer = io.BytesIO()
                plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                buffer.seek(0)
                visualizations["categorical_distribution"] = base64.b64encode(buffer.getvalue()).decode()
                plt.close()

            # Pie chart for first categorical column
            if len(categorical_cols) > 0:
                col = categorical_cols[0]
                value_counts = self.df[col].value_counts().head(8)
                plt.figure(figsize=(8, 8))
                plt.pie(value_counts.values, labels=value_counts.index.astype(str), autopct='%1.1f%%', startangle=140)
                plt.title(f'Composition of {col}')
                buffer = io.BytesIO()
                plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                buffer.seek(0)
                visualizations["categorical_pie"] = base64.b64encode(buffer.getvalue()).decode()
                plt.close()

            # Missing values chart
            missing = self.df.isnull().sum()
            missing = missing[missing > 0].sort_values(ascending=False).head(15)
            if len(missing) > 0:
                plt.figure(figsize=(10, 6))
                sns.barplot(x=missing.values, y=missing.index)
                plt.title('Top Missing Values by Column')
                plt.xlabel('Missing Count')
                plt.ylabel('Column')
                buffer = io.BytesIO()
                plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                buffer.seek(0)
                visualizations["missing_values"] = base64.b64encode(buffer.getvalue()).decode()
                plt.close()

            # Time trend chart for date + amount
            datetime_cols = self.df.select_dtypes(include=['datetime64[ns]', 'datetime64']).columns
            amount_col = next((c for c in self.df.columns if c.lower() in {"amount", "revenue", "price"}), None)
            if len(datetime_cols) > 0 and amount_col:
                date_col = datetime_cols[0]
                series = pd.to_numeric(self.df[amount_col], errors='coerce')
                trend = pd.DataFrame({"date": self.df[date_col], "amount": series}).dropna()
                if len(trend) > 0:
                    trend = trend.groupby(trend["date"].dt.date)["amount"].sum().sort_index().tail(60)
                    plt.figure(figsize=(12, 5))
                    plt.plot(trend.index.astype(str), trend.values, marker='o', linewidth=1)
                    plt.xticks(rotation=45)
                    plt.title(f'Revenue Trend ({amount_col})')
                    plt.xlabel('Date')
                    plt.ylabel('Total Amount')
                    plt.tight_layout()
                    buffer = io.BytesIO()
                    plt.savefig(buffer, format='png', dpi=150, bbox_inches='tight')
                    buffer.seek(0)
                    visualizations["time_trend"] = base64.b64encode(buffer.getvalue()).decode()
                    plt.close()
        
        except Exception as e:
            logger.error(f"Error generating visualizations: {e}")
            visualizations["error"] = str(e)
        
        return visualizations


# Example usage and testing
if __name__ == "__main__":
    # Create sample data for testing
    sample_data = pd.DataFrame({
        'customer_id': range(1, 101),
        'age': np.random.normal(35, 10, 100),
        'income': np.random.normal(50000, 15000, 100),
        'purchases': np.random.poisson(5, 100),
        'category': np.random.choice(['A', 'B', 'C', 'D'], 100),
        'satisfaction': np.random.uniform(1, 5, 100)
    })
    
    # Save sample data
    sample_data.to_csv('/tmp/sample_data.csv', index=False)
    
    # Test the insights generator
    generator = DataInsightsGenerator()
    
    # Read file and encode
    with open('/tmp/sample_data.csv', 'rb') as f:
        file_content = base64.b64encode(f.read()).decode()
    
    insights = generator.analyze_csv(file_content, "sample_data.csv")
    
    print("=== DATA INSIGHTS GENERATED ===")
    print(f"Dataset Shape: {insights['dataset_overview']['shape']}")
    print(f"Data Quality Grade: {insights['data_quality']['grade']}")
    print(f"Recommendations: {len(insights['recommendations'])}")
    print("\n=== INSIGHTS GENERATION COMPLETE ===")
