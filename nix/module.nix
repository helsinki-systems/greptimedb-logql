self:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.greptimedb-logql;
  inherit (lib) mkOption types;
in
{
  options.services.greptimedb-logql = {
    enable = lib.mkEnableOption "greptimedb-logql, Loki's query API on top of GreptimeDB";

    package = mkOption {
      type = types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "greptimedb-logql.packages.\${pkgs.stdenv.hostPlatform.system}.default";
      description = "The greptimedb-logql package. Override with `withOtel = true` for OTLP tracing.";
    };

    listen = mkOption {
      type = types.str;
      default = "127.0.0.1:3100";
      example = "[::]:3100";
      description = "Address the Loki API listens on.";
    };

    openFirewall = mkOption {
      type = types.bool;
      default = false;
      description = "Open the port of `listen` in the firewall.";
    };

    greptime = {
      url = mkOption {
        type = types.str;
        default = "http://127.0.0.1:4000";
        description = "GreptimeDB HTTP API.";
      };
      database = mkOption {
        type = types.str;
        default = "public";
        description = "Database holding the log table.";
      };
      table = mkOption {
        type = types.str;
        default = "loki_logs";
        description = "Table GreptimeDB's Loki push API writes to.";
      };
      username = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "GreptimeDB user, if authentication is enabled.";
      };
      passwordFile = mkOption {
        type = types.nullOr types.path;
        default = null;
        example = "/run/secrets/greptime-password";
        description = "File containing the GreptimeDB password. Passed in as a systemd credential.";
      };
    };

    environment = mkOption {
      type = types.attrsOf types.str;
      default = { };
      example = {
        RUST_LOG = "info,greptimedb_logql=debug";
        MAX_ENTRIES = "10000";
      };
      description = "Extra environment variables, e.g. limits or `RUST_LOG`. See `greptimedb-logql --help`.";
    };

    extraArgs = mkOption {
      type = types.listOf types.str;
      default = [ ];
      description = "Extra command line arguments.";
    };
  };

  config = lib.mkIf cfg.enable {
    networking.firewall.allowedTCPPorts = lib.mkIf cfg.openFirewall [
      (lib.toInt (lib.last (lib.splitString ":" cfg.listen)))
    ];

    systemd.services.greptimedb-logql = {
      description = "Loki query API on top of GreptimeDB";
      wantedBy = [ "multi-user.target" ];
      wants = [ "network-online.target" ];
      after = [ "network-online.target" ];

      environment = {
        LISTEN = cfg.listen;
        GREPTIME_URL = cfg.greptime.url;
        GREPTIME_DATABASE = cfg.greptime.database;
        GREPTIME_TABLE = cfg.greptime.table;
      }
      // lib.optionalAttrs (cfg.greptime.username != null) {
        GREPTIME_USERNAME = cfg.greptime.username;
      }
      // lib.optionalAttrs (cfg.greptime.passwordFile != null) {
        GREPTIME_PASSWORD_FILE = "%d/greptime-password";
      }
      // cfg.environment;

      serviceConfig = {
        ExecStart = "${lib.getExe cfg.package} ${lib.escapeShellArgs cfg.extraArgs}";
        Restart = "on-failure";
        DynamicUser = true;
        LoadCredential = lib.optional (
          cfg.greptime.passwordFile != null
        ) "greptime-password:${cfg.greptime.passwordFile}";

        CapabilityBoundingSet = "";
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        PrivateUsers = true;
        ProcSubset = "pid";
        ProtectClock = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectProc = "invisible";
        ProtectSystem = "strict";
        RemoveIPC = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        SystemCallArchitectures = "native";
        SystemCallFilter = [
          "@system-service"
          "~@privileged"
          "~@resources"
        ];
        UMask = "0077";
      };
    };
  };
}
