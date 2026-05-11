const notFound = (req, res) => {
  return res.status(404).json({
    status: false,
    message: `Route ${req.originalUrl} not found`
  });
};

const methodNotAllowed = (req, res) => {
  return res.status(405).json({
    status: false,
    message: `Method ${req.method} is not allowed on ${req.originalUrl}`
  });
};

module.exports = { notFound, methodNotAllowed };
