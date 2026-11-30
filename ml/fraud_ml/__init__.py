"""Layer 2 training library. Modules:

  data        training data from Feast
  split       the time split
  train       the trainers
  evaluate    evaluation
  registry    the MLflow registry
  validation  validation checks
  profile     the reference profile for drift
  spark       the Spark session, local or on Kubernetes
  steps       the 7 pipeline steps; each KFP component calls one of them
"""
