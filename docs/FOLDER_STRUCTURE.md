# Documentation & Testing Structure

## 📁 New Folder Structure

The project has been reorganized for better clarity:

### Documentation Folder (`docs/`)
All documentation files (except README.md) are now in the `docs/` folder:

```
docs/
├── QUICKSTART.md      → 5-minute setup guide
├── CONFIGURATION.md   → Environment setup & security
├── DEPLOYMENT.md      → Production deployment patterns
└── CONTRIBUTING.md    → Customization & advanced features
```

### Test Files Folder (`ToAdd/`)
Pre-created HTML test files ready for testing:

```
ToAdd/
├── machine_learning_fundamentals.html
├── cloud_computing_architecture.html
├── cybersecurity_best_practices.html
├── data_science_analytics.html
├── database_systems_design.html
├── devops_continuous_integration.html
├── blockchain_technology_applications.html
├── internet_of_things_systems.html
├── microservices_architecture.html
├── software_testing_quality_assurance.html
└── web_development_modern_practices.html
```

**Total: 11 test HTML files** ready to be moved to `webpages/` for testing.

## 🧪 How to Use Test Files

### Option 1: Move One File at a Time
```bash
# Test with a single file
mv ToAdd/machine_learning_fundamentals.html webpages/

# Watch it get processed in consumer terminal
# Once verified, move another
mv ToAdd/cloud_computing_architecture.html webpages/
```

### Option 2: Copy Instead of Move (Reusable)
```bash
# Copy to test (keeps original in ToAdd/)
cp ToAdd/machine_learning_fundamentals.html webpages/

# Later, reset by deleting and re-copying
rm webpages/machine_learning_fundamentals.html
cp ToAdd/machine_learning_fundamentals.html webpages/
```

### Option 3: Batch Testing
```bash
# Move multiple files at once
mv ToAdd/machine_learning_fundamentals.html \
   ToAdd/cloud_computing_architecture.html \
   ToAdd/data_science_analytics.html \
   webpages/

# Or move ALL files (use with caution - 11 files!)
mv ToAdd/*.html webpages/
```

### Option 4: Staged Testing
```bash
# Stage 1: Test with 2 files
cp ToAdd/machine_learning_fundamentals.html webpages/
cp ToAdd/cloud_computing_architecture.html webpages/

# Verify processing works correctly
# Check logs, verify vectors in Databricks

# Stage 2: Add more files
cp ToAdd/data_science_analytics.html webpages/
cp ToAdd/cybersecurity_best_practices.html webpages/

# Stage 3: Test UPDATE operation
# Modify content in webpages/machine_learning_fundamentals.html
# Producer will detect change and publish UPDATE event

# Stage 4: Test DELETE operation
rm webpages/machine_learning_fundamentals.html
# Producer will detect deletion and publish DELETE event
```

## 📖 Updated Documentation References

All documentation has been updated to reflect the new structure:

### From Root Directory (README.md)
- Quick Start: [docs/QUICKSTART.md](docs/QUICKSTART.md)
- Configuration: [docs/CONFIGURATION.md](docs/CONFIGURATION.md)
- Deployment: [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)
- Contributing: [docs/CONTRIBUTING.md](docs/CONTRIBUTING.md)

### From docs/ Directory (Cross-references)
```markdown
# All references within docs/ are now relative
[QUICKSTART.md](QUICKSTART.md)
[CONFIGURATION.md](CONFIGURATION.md)
[DEPLOYMENT.md](DEPLOYMENT.md)
[CONTRIBUTING.md](CONTRIBUTING.md)

# Reference to root README
[README.md](../README.md)
```

## 🎯 Testing Workflow Example

Here's a complete testing workflow using the new structure:

```bash
# 1. Ensure services are running
docker-compose up -d
python3 producer.py > producer.log 2>&1 &
python3 consumer.py

# 2. Test ADD operation
mv ToAdd/machine_learning_fundamentals.html webpages/

# Expected output in producer.log:
# "Message sent successfully: ADD - machine_learning_fundamentals.html"

# Expected output in consumer terminal:
# "📥 Processing event: ADD - machine_learning_fundamentals.html"
# "✅ Successfully inserted X chunks for page_id: machine_learning_fundamentals.html"

# 3. Verify in Databricks
# Navigate to: Data → Vector Search → ath_catalog.ai_agent.webpage_vectors_index
# Should see vectors with page_id = "machine_learning_fundamentals.html"

# 4. Test UPDATE operation
echo "<h2>New Section</h2><p>Added content</p>" >> webpages/machine_learning_fundamentals.html

# Expected: Producer detects change, consumer updates vectors

# 5. Test DELETE operation
rm webpages/machine_learning_fundamentals.html

# Expected: Producer detects deletion, consumer removes vectors

# 6. File is still in ToAdd/ (if you copied instead of moved)
ls ToAdd/machine_learning_fundamentals.html
# Can reuse for future tests
```

## 🔄 Resetting Test Environment

If you want to start fresh:

```bash
# 1. Clear webpages/ folder
rm webpages/*.html

# 2. Reset Kafka (optional - clears all messages)
docker-compose down -v
docker-compose up -d

# 3. All test files are still in ToAdd/ folder
ls ToAdd/
# Ready to test again!
```

## 💡 Tips

### Keep ToAdd/ Folder Clean
- **Don't edit files in ToAdd/** - treat them as templates
- **Always copy or move** to webpages/ for testing
- **ToAdd/ is not monitored** by the producer (only webpages/ is watched)

### Test File Naming
The test files have descriptive names reflecting their content:
- `machine_learning_fundamentals.html` - ML concepts
- `cloud_computing_architecture.html` - Cloud architecture
- `cybersecurity_best_practices.html` - Security practices
- etc.

This makes it easy to identify what content you're testing with.

### Verifying Processing
After moving/copying a file to webpages/:

1. **Check producer.log**: Should see "Message sent successfully"
2. **Check consumer terminal**: Should see "Successfully inserted X chunks"
3. **Check Databricks**: Vectors should appear in index
4. **Monitor timing**: Note how long processing takes for performance benchmarking

### Bulk Testing
If you want to test with all 11 files:

```bash
# Move all at once
mv ToAdd/*.html webpages/

# Monitor in real-time
tail -f producer.log

# Consumer will process all 11 files
# Total expected chunks: ~70-100 (varies by file size)
# Total processing time: ~2-3 minutes (varies by embedding API)
```

## 📚 Documentation Navigation

- **Start here**: [README.md](../README.md) - Project overview
- **Then read**: [docs/QUICKSTART.md](QUICKSTART.md) - Get running in 5 minutes
- **Configure**: [docs/CONFIGURATION.md](CONFIGURATION.md) - Environment setup
- **Deploy**: [docs/DEPLOYMENT.md](DEPLOYMENT.md) - Production patterns
- **Customize**: [docs/CONTRIBUTING.md](CONTRIBUTING.md) - Advanced features

All links updated to reflect new folder structure! ✅
