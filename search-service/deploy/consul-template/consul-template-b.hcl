consul {
  address = "127.0.0.1:8500"

  retry {
    enabled  = true
    attempts = 12
    backoff  = "250ms"
  }
}

template {
  source      = "../nginx/search-upstream-b.conf.ctmpl"
  destination = "../nginx/generated/search-upstream-b.conf"
  perms       = 0644
}
