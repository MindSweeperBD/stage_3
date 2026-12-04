
consul {
  address = "127.0.0.1:8500"

  retry {
    enabled  = true
    attempts = 12
    backoff  = "250ms"
  }
}

template {
  source      = "C:/Users/vicra/PycharmProjects/stage_3/search-service/deploy/nginx/search-upstream-b.conf.ctmpl"
  destination = "C:/nginx/conf/conf.d/search-upstream-b.conf"
  perms       = 0644
}
