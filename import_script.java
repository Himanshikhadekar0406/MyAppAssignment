import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonMappingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.IndexOptions;
import org.bson.Document;

import java.io.FileNotFoundException;
import java.io.FileReader;
import java.io.IOException;
import java.time.Instant;
import java.util.*;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

public class MongoDataImport {
    private static final Logger logger = Logger.getLogger(MongoDataImport.class.getName());
    static {
        // Basic logging setup
        java.util.logging.ConsoleHandler handler = new java.util.logging.ConsoleHandler();
        handler.setLevel(Level.INFO);
        logger.addHandler(handler);
        logger.setLevel(Level.INFO);
    }

    private static List<Document> loadJsonFile(String filepath) {
        "Load JSON data from file";
        try {
            ObjectMapper objectMapper = new ObjectMapper();
            try (FileReader fileReader = new FileReader(filepath)) {
                List<Map<String, Object>> dataList = objectMapper.readValue(fileReader, new TypeReference<List<Map<String, Object>>>() {});
                return dataList.stream().map(Document::new).collect(Collectors.toList());
            }
        } catch (FileNotFoundException e) {
            logger.log(Level.SEVERE, "File not found: " + filepath);
            return null;
        } catch (JsonMappingException | IOException e) {
            logger.log(Level.SEVERE, "Invalid JSON in " + filepath + ": " + e.getMessage());
            return null;
        }
    }

 private static boolean importDataToMongoDB() {
        "Import sample data to MongoDB";
        // MongoDB connection
        String MONGO_URL = System.getenv('MONGO_URL',"mongodb://localhost:27017");
        if (MONGO_URL == null) {
            MONGO_URL = "mongodb://localhost:27017";
        }
        String DB_NAME = System.getenv('DB_NAME',"product_explorer_db");
        if (DB_NAME == null) {
            DB_NAME = "product_explorer_db";
        }
        MongoClient client = null;
        try {
            client = MongoClients.create(MONGO_URL);
            MongoDatabase db = client.getDatabase(DB_NAME);
            logger.info("Connected to MongoDB: " + MONGO_URL);
            // Test connection
            db.runCommand(new Document("ping", 1));
            logger.info("MongoDB connection successful");
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Failed to connect to MongoDB: " + e.getMessage());
            if (client != null) {
                client.close();
            }
            return false;
        }
        dataFiles.put("product", "/app/database/sample_data/product.json");
        dataFiles.put("product_detail", "/app/database/sample_data/product_detail.json");
        dataFiles.put("review", "/app/database/sample_data/review.json");
        dataFiles.put("scrape_job", "/app/database/sample_data/scrape_job.json");
        int successCount = 0;
        MongoDatabase db = client.getDatabase(DB_NAME);
        for (Map.Entry<String, String> entry : dataFiles.entrySet()) {
            String collectionName = entry.getKey();
            String filePath = entry.getValue();
            try {
                logger.info("Importing " + collectionName + " from " + filePath);
                // Load data from JSON file
                List<Document> data = loadJsonFile(filePath);
                if (data == null || data.isEmpty()) {
                    continue;
                }
// Get collection
                MongoCollection<Document> collection = db.getCollection(collectionName);
                // Check if collection already has data
                long existingCount = collection.countDocuments();
                if (existingCount > 0) {
                    logger.info("Collection '" + collectionName + "' already has " + existingCount + " documents. Skipping...");
                    continue;
                }
                // Add timestamps to documents if not present
                Instant currentTime = Instant.now();
                Set<String> scrapeCollections = Set.of("navigation", "category", "product", "product_detail");
                for (Document doc : data) {
                    if (!doc.containsKey("created_at")) {
                        doc.append("created_at", currentTime);
                    }
                    if (!doc.containsKey("last_scraped_at") && scrapeCollections.contains(collectionName)) {
                        doc.append("last_scraped_at", currentTime);
                    }
                }
 // Insert data
                List<InsertOneResult> results = new ArrayList<>();
                for (Document doc : data) {
                    results.add(collection.insertOne(doc));
                }
                int insertedCount = results.size();
                logger.info("Successfully inserted " + insertedCount + " documents into '" + collectionName + "'");
                successCount++;
            } catch (Exception e) {
                logger.log(Level.SEVERE, "Error importing " + collectionName + ": " + e.getMessage());
                continue;
            }
        }
        // Create indexes for better performance
        try {
            logger.info("Creating database indexes...");
            
            MongoCollection<Document> navigation = db.getCollection("navigation");
            navigation.createIndex(new Document("slug", 1), new IndexOptions().unique(true));
            navigation.createIndex(new Document("last_scraped_at", 1));
            
            MongoCollection<Document> category = db.getCollection("category");
            category.createIndex(new Document("navigation_id", 1));
            category.createIndex(new Document("parent_id", 1));
            category.createIndex(new Document("slug", 1), new IndexOptions().unique(true));
            
            MongoCollection<Document> product = db.getCollection("product");
            product.createIndex(new Document("source_id", 1), new IndexOptions().unique(true));
            product.createIndex(new Document("category_id", 1));
            product.createIndex(new Document("title", "text").append("author", "text"));
            product.createIndex(new Document("price", 1));
            product.createIndex(new Document("last_scraped_at", 1));

              MongoCollection<Document> productDetail = db.getCollection("product_detail");
            productDetail.createIndex(new Document("product_id", 1), new IndexOptions().unique(true));
            productDetail.createIndex(new Document("ratings_avg", -1));
            MongoCollection<Document> review = db.getCollection("review");
            review.createIndex(new Document("product_id", 1));
            review.createIndex(new Document("rating", -1));
            review.createIndex(new Document("created_at", -1));
            MongoCollection<Document> scrapeJob = db.getCollection("scrape_job");
            scrapeJob.createIndex(new Document("target_url", 1));
            scrapeJob.createIndex(new Document("status", 1));
            scrapeJob.createIndex(new Document("started_at", -1));
            logger.info("Database indexes created successfully");
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error creating indexes: " + e.getMessage());
        }
        / Close connection
        client.close();
        logger.info("Data import completed. Successfully imported " + successCount + "/" + dataFiles.size() + " collections");
        return successCount == dataFiles.size();
    }
    private static boolean verifyImport() {
        String MONGO_URL = System.getenv("MONGO_URL");
        if (MONGO_URL == null) {
            MONGO_URL = "mongodb://localhost:27017";
        }
        String DB_NAME = System.getenv("DB_NAME");
        if (DB_NAME == null) {
            DB_NAME = "product_explorer_db";
        }
        MongoClient client = null;
        try {
            client = MongoClients.create(MONGO_URL);
            MongoDatabase db = client.getDatabase(DB_NAME);
            logger.info("Verifying data import...");
            Map<String, Integer> collectionsCheck = new HashMap<>();
            collectionsCheck.put("navigation", 5);
            collectionsCheck.put("category", 6);
            collectionsCheck.put("product", 6);
            collectionsCheck.put("product_detail", 3);
            collectionsCheck.put("review", 4);
            collectionsCheck.put("scrape_job", 3);

         boolean allGood = true;
            for (Map.Entry<String, Integer> entry : collectionsCheck.entrySet()) {
                String collectionName = entry.getKey();
                int expectedCount = entry.getValue();
                MongoCollection<Document> collection = db.getCollection(collectionName);
                long actualCount = collection.countDocuments();
                if (actualCount == expectedCount) {
                    logger.info("✓ " + collectionName + ": " + actualCount + "/" + expectedCount + " documents");
                } else {
                    logger.log(Level.WARNING, "✗ " + collectionName + ": " + actualCount + "/" + expectedCount + " documents");
                    allGood = false;
                }
            }
             if (allGood) {
                logger.info("✓ All data imported successfully!");
            } else {
                logger.log(Level.WARNING, "⚠ Some collections have unexpected document counts");
            }
            client.close();
            return allGood;
        } catch (Exception e) {
            logger.log(Level.SEVERE, "Error verifying import: " + e.getMessage());
            if (client != null) {
                client.close();
            }
            return false;
        }
    }
    public static void main(String[] args) {
        "Run the import script";
        System.out.println("🚀 Starting MongoDB data import...");
        System.out.println("==================================================");
        // Import data
        boolean importSuccess = importDataToMongoDB();
        if (importSuccess) {
            System.out.println("\n" + "==================================================");
            System.out.println("📊 Verifying import...");
            verifyImport();
            System.out.println("\n🎉 Database setup complete!");
            System.out.println("\n📍 Next steps:");
            System.out.println("1. Open MongoDB Compass: mongodb://localhost:27017");
            System.out.println("2. Navigate to 'product_explorer_db' database");
            System.out.println("3. Explore the collections and data");
            System.out.println("4. Start the FastAPI backend server");
            System.out.println("5. Start the React frontend server");
        } else {
            System.out.println("\n❌ Import failed. Check logs above for details.");
            System.exit(1);
        }
    }
}



