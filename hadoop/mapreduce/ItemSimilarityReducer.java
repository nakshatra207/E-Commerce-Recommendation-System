package com.ecommerce.recommendation;

import java.io.IOException;
import java.util.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Second-pass Reducer for item-based collaborative filtering.
 *
 * Receives (user_id, [product_id:rating, ...]) — all products rated by
 * each user.  Emits pairwise cosine similarity between every pair of
 * products that share at least MIN_COMMON_USERS users.
 *
 * Output: (product_A, product_B:similarity_score)
 */
public class ItemSimilarityReducer extends Reducer<Text, Text, Text, Text> {

    private static final int MIN_COMMON_USERS = 2;
    private static final double SIMILARITY_THRESHOLD = 0.05;
    private static final int TOP_N = 20;

    private Text resultKey = new Text();
    private Text resultValue = new Text();

    // Accumulate (product_id -> rating) for the current user
    private Map<String, Double> productRatings = new HashMap<>();

    // Global: (product_pair -> list of (r1*r2, r1^2, r2^2)) for cosine sim
    // We accumulate dot products and norms incrementally.
    // productPairData: "pA|pB" -> [dotProduct, normA, normB]
    private Map<String, double[]> productPairData = new HashMap<>();

    @Override
    public void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        productRatings.clear();

        // Collect all (product -> rating) for this user
        for (Text value : values) {
            String[] parts = value.toString().split(":");
            if (parts.length != 2) continue;
            try {
                String productId = parts[0].trim();
                double rating = Double.parseDouble(parts[1].trim());
                productRatings.put(productId, rating);
            } catch (NumberFormatException e) {
                continue;
            }
        }

        if (productRatings.size() < 2) return;

        // For every pair of products this user rated, accumulate similarity data
        List<String> products = new ArrayList<>(productRatings.keySet());
        for (int i = 0; i < products.size(); i++) {
            for (int j = i + 1; j < products.size(); j++) {
                String pA = products.get(i);
                String pB = products.get(j);

                // Ensure consistent ordering
                String pairKey;
                if (pA.compareTo(pB) < 0) {
                    pairKey = pA + "|" + pB;
                } else {
                    pairKey = pB + "|" + pA;
                }

                double rA = productRatings.get(pA);
                double rB = productRatings.get(pB);

                double[] data = productPairData.getOrDefault(pairKey, new double[4]);
                data[0] += rA * rB;  // dot product
                data[1] += rA * rA;  // norm A squared
                data[2] += rB * rB;  // norm B squared
                data[3] += 1;        // common user count
                productPairData.put(pairKey, data);
            }
        }
    }

    @Override
    protected void cleanup(Context context) throws IOException, InterruptedException {
        // Compute and emit final cosine similarities
        // Group by product for top-N filtering
        Map<String, List<Map.Entry<String, Double>>> similarityByProduct = new HashMap<>();

        for (Map.Entry<String, double[]> entry : productPairData.entrySet()) {
            String[] pair = entry.getKey().split("\\|");
            double[] data = entry.getValue();

            if (data[3] < MIN_COMMON_USERS) continue;

            double dotProduct = data[0];
            double normA = Math.sqrt(data[1]);
            double normB = Math.sqrt(data[2]);

            if (normA == 0 || normB == 0) continue;

            double similarity = dotProduct / (normA * normB);

            if (similarity < SIMILARITY_THRESHOLD) continue;

            String pA = pair[0];
            String pB = pair[1];

            similarityByProduct.computeIfAbsent(pA, k -> new ArrayList<>())
                    .add(new AbstractMap.SimpleEntry<>(pB, similarity));
            similarityByProduct.computeIfAbsent(pB, k -> new ArrayList<>())
                    .add(new AbstractMap.SimpleEntry<>(pA, similarity));
        }

        // Emit top-N similar products for each product
        for (Map.Entry<String, List<Map.Entry<String, Double>>> entry : similarityByProduct.entrySet()) {
            String productId = entry.getKey();
            List<Map.Entry<String, Double>> similar = entry.getValue();
            similar.sort((a, b) -> Double.compare(b.getValue(), a.getValue()));

            int count = 0;
            for (Map.Entry<String, Double> sim : similar) {
                if (count >= TOP_N) break;
                resultKey.set(productId);
                resultValue.set(sim.getKey() + ":" + String.format("%.4f", sim.getValue()));
                context.write(resultKey, resultValue);
                count++;
            }
        }
    }
}
