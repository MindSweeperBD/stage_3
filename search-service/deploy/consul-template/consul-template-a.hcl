consul {
  address = "127.0.0.1:8500"

  retry {
    enabled  = true
    attempts = 12
    backoff  = "250ms"
  }
}

template {
  source      = "/etc/nginx/templates/search-upstream-a.conf.ctmpl"
  destination = "/etc/nginx/conf.d/search-upstream-a.conf"
  perms       = 0644
  command     = "nginx -t && nginx -s reload"
}
