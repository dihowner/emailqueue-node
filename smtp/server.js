const express = require("express");
const helmet = require("helmet");
const cors = require("cors");
const db = require("./config/db");
const emailRoutes = require('./routes/emailqueue');
const { notFound } = require("./middleware/allow_method");

const app = express();

app.use(helmet());
app.use(cors());
app.use(express.json({ limit: '500mb' }));
app.use(express.urlencoded({ extended: false, limit: '500mb' }));

const PORT = process.env.PORT || 3000;

app.use(emailRoutes);

// Handle unregistered routes
app.use(notFound);

app.listen(PORT, () => {
  console.log(`Server running on port ${PORT}`);
});
